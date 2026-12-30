// Offscreen rasterization. The optional mapped-buffer check is for a VM, not vtest.
#include <errno.h>
#include <spawn.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <vulkan/vulkan.h>
#include "vert.h"
#include "frag.h"
#include "verify.h"

#define CHECK(call)                                                                                    \
    do {                                                                                               \
        VkResult r = (call);                                                                           \
        if (r != VK_SUCCESS) {                                                                         \
            fprintf(stderr, "%s failed (%d)\n", #call, r);                                             \
            exit(1);                                                                                   \
        }                                                                                              \
    } while (0)
#define REQUIRE(test)                                                                                  \
    do {                                                                                               \
        if (!(test)) {                                                                                 \
            fprintf(stderr, "failed: %s\n", #test);                                                    \
            exit(1);                                                                                   \
        }                                                                                              \
    } while (0)

static VkShaderModule shader(VkDevice dev, const uint32_t *code, size_t size) {
    VkShaderModuleCreateInfo info = {
        .sType = VK_STRUCTURE_TYPE_SHADER_MODULE_CREATE_INFO, .codeSize = size, .pCode = code};
    VkShaderModule module;
    CHECK(vkCreateShaderModule(dev, &info, NULL, &module));
    return module;
}

enum { MiB = 1024 * 1024, Chunk = 64 * MiB, MaxPairs = 9 };

// Start another Vulkan client while all of our mappings are live. It uses a
// different pattern and destroys its context before we submit our own copy.
static void peer_copy(void) {
    extern char **environ;
    char *argv[] = {"triangle", "--peer", NULL};
    pid_t child, done;
    int status;
    fflush(stdout);
    REQUIRE(posix_spawn(&child, "/proc/self/exe", NULL, NULL, argv, environ) == 0);
    do {
        done = waitpid(child, &status, 0);
    } while (done < 0 && errno == EINTR);
    REQUIRE(done == child && WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

static void submit_copy(VkDevice dev, VkCommandBuffer cmd, VkQueue queue, VkFence fence) {
    VkSemaphoreTypeCreateInfo type = {.sType = VK_STRUCTURE_TYPE_SEMAPHORE_TYPE_CREATE_INFO,
                                      .semaphoreType = VK_SEMAPHORE_TYPE_TIMELINE};
    VkSemaphoreCreateInfo create = {.sType = VK_STRUCTURE_TYPE_SEMAPHORE_CREATE_INFO, .pNext = &type};
    VkSemaphore timeline;
    CHECK(vkCreateSemaphore(dev, &create, NULL, &timeline));
    const uint64_t start = 1, finish = 2;
    VkTimelineSemaphoreSubmitInfo values = {.sType = VK_STRUCTURE_TYPE_TIMELINE_SEMAPHORE_SUBMIT_INFO,
                                            .waitSemaphoreValueCount = 1,
                                            .pWaitSemaphoreValues = &start,
                                            .signalSemaphoreValueCount = 1,
                                            .pSignalSemaphoreValues = &finish};
    VkPipelineStageFlags stage = VK_PIPELINE_STAGE_TRANSFER_BIT;
    VkSubmitInfo submit = {.sType = VK_STRUCTURE_TYPE_SUBMIT_INFO,
                           .pNext = &values,
                           .waitSemaphoreCount = 1,
                           .pWaitSemaphores = &timeline,
                           .pWaitDstStageMask = &stage,
                           .commandBufferCount = 1,
                           .pCommandBuffers = &cmd,
                           .signalSemaphoreCount = 1,
                           .pSignalSemaphores = &timeline};
    CHECK(vkQueueSubmit(queue, 1, &submit, fence));
    // The device must wait for the guest CPU. Even a fast GPU cannot have
    // completed this fence yet. Release the queue before asserting the result.
    VkResult pending = vkGetFenceStatus(dev, fence);
    VkSemaphoreSignalInfo signal = {
        .sType = VK_STRUCTURE_TYPE_SEMAPHORE_SIGNAL_INFO, .semaphore = timeline, .value = start};
    CHECK(vkSignalSemaphore(dev, &signal));
    REQUIRE(pending == VK_NOT_READY);
    VkSemaphoreWaitInfo wait = {.sType = VK_STRUCTURE_TYPE_SEMAPHORE_WAIT_INFO,
                                .semaphoreCount = 1,
                                .pSemaphores = &timeline,
                                .pValues = &finish};
    CHECK(vkWaitSemaphores(dev, &wait, 5000000000ULL));
    CHECK(vkWaitForFences(dev, 1, &fence, VK_TRUE, 5000000000ULL));
    uint64_t counter;
    CHECK(vkGetSemaphoreCounterValue(dev, timeline, &counter));
    REQUIRE(counter == finish);
    vkDestroySemaphore(dev, timeline, NULL);
}

// Keep both sides mapped at the same time. GPU-local images alone do not
// exercise the host-visible PCI BAR or the lifetime of multiple KVM slots.
static void mapped_copy(VkDevice dev, const VkPhysicalDeviceMemoryProperties *memory,
                        VkCommandBuffer cmd, VkQueue queue, VkFence fence, unsigned pairs, bool peer) {
    VkBuffer buffers[2 * MaxPairs];
    VkDeviceMemory allocations[2 * MaxPairs];
    uint32_t *words[2 * MaxPairs];
    VkBufferCreateInfo info = {.sType = VK_STRUCTURE_TYPE_BUFFER_CREATE_INFO,
                               .size = Chunk,
                               .usage =
                                   VK_BUFFER_USAGE_TRANSFER_SRC_BIT | VK_BUFFER_USAGE_TRANSFER_DST_BIT};
    VkMemoryPropertyFlags flags =
        VK_MEMORY_PROPERTY_HOST_VISIBLE_BIT | VK_MEMORY_PROPERTY_HOST_COHERENT_BIT;
    const unsigned prefix = peer ? 0x80 : 0;
    REQUIRE(pairs && pairs <= MaxPairs);
    for (unsigned i = 0; i < 2 * pairs; ++i) {
        CHECK(vkCreateBuffer(dev, &info, NULL, &buffers[i]));
        VkMemoryRequirements req;
        vkGetBufferMemoryRequirements(dev, buffers[i], &req);
        uint32_t type = UINT32_MAX;
        for (uint32_t t = 0; t < memory->memoryTypeCount; ++t) {
            VkMemoryPropertyFlags properties = memory->memoryTypes[t].propertyFlags;
            if ((req.memoryTypeBits & (1u << t)) && (properties & flags) == flags) {
                type = t;
                if (properties & VK_MEMORY_PROPERTY_HOST_CACHED_BIT)
                    break;
            }
        }
        REQUIRE(type != UINT32_MAX && req.size == Chunk);
        VkMemoryAllocateInfo alloc = {.sType = VK_STRUCTURE_TYPE_MEMORY_ALLOCATE_INFO,
                                      .allocationSize = req.size,
                                      .memoryTypeIndex = type};
        CHECK(vkAllocateMemory(dev, &alloc, NULL, &allocations[i]));
        CHECK(vkBindBufferMemory(dev, buffers[i], allocations[i], 0));
        void *mapped;
        CHECK(vkMapMemory(dev, allocations[i], 0, Chunk, 0, &mapped));
        words[i] = mapped;
        for (unsigned j = 0; j < Chunk / sizeof(uint32_t); ++j)
            words[i][j] = i < pairs ? ((prefix + i + 1) << 24) | j : 0;
    }
    if (!peer)
        peer_copy();
    VkCommandBufferBeginInfo begin = {.sType = VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO};
    CHECK(vkBeginCommandBuffer(cmd, &begin));
    VkBufferCopy range = {.size = Chunk};
    for (unsigned i = 0; i < pairs; ++i)
        vkCmdCopyBuffer(cmd, buffers[i], buffers[i + pairs], 1, &range);
    VkMemoryBarrier host = {.sType = VK_STRUCTURE_TYPE_MEMORY_BARRIER,
                            .srcAccessMask = VK_ACCESS_TRANSFER_WRITE_BIT,
                            .dstAccessMask = VK_ACCESS_HOST_READ_BIT};
    vkCmdPipelineBarrier(cmd, VK_PIPELINE_STAGE_TRANSFER_BIT, VK_PIPELINE_STAGE_HOST_BIT, 0, 1, &host,
                         0, NULL, 0, NULL);
    CHECK(vkEndCommandBuffer(cmd));
    submit_copy(dev, cmd, queue, fence);
    for (unsigned i = 0; i < 2 * pairs; ++i) {
        const unsigned tag = (prefix + i % pairs + 1) << 24;
        for (unsigned j = 0; j < Chunk / sizeof(uint32_t); ++j)
            REQUIRE(words[i][j] == (tag | j));
        vkUnmapMemory(dev, allocations[i]);
        vkDestroyBuffer(dev, buffers[i], NULL);
        vkFreeMemory(dev, allocations[i], NULL);
    }
    printf("Verified %s%u MiB mapped across %u buffers, timeline 0 -> 1 -> 2\n", peer ? "peer " : "",
           2 * pairs * (Chunk / MiB), 2 * pairs);
}

int main(int argc, char **argv) {
    unsigned pairs = 0;
    bool peer = argc == 2 && !strcmp(argv[1], "--peer");
    if (peer || (argc == 2 && !strcmp(argv[1], "--mapped")))
        pairs = 1;
    else if (argc == 2 && !strcmp(argv[1], "--mapped-large"))
        pairs = MaxPairs;
    else
        REQUIRE(argc == 1);
    VkApplicationInfo app = {.sType = VK_STRUCTURE_TYPE_APPLICATION_INFO,
                             .apiVersion = VK_API_VERSION_1_2};
    VkInstanceCreateInfo instance_info = {.sType = VK_STRUCTURE_TYPE_INSTANCE_CREATE_INFO,
                                          .pApplicationInfo = &app};
    VkInstance instance;
    CHECK(vkCreateInstance(&instance_info, NULL, &instance));
    VkPhysicalDevice gpu;
    uint32_t count = 1;
    CHECK(vkEnumeratePhysicalDevices(instance, &count, &gpu));
    REQUIRE(count == 1);
    VkPhysicalDeviceDriverProperties driver = {.sType =
                                                   VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_DRIVER_PROPERTIES};
    VkPhysicalDeviceProperties2 props = {.sType = VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_PROPERTIES_2,
                                         .pNext = &driver};
    vkGetPhysicalDeviceProperties2(gpu, &props);
    printf("Renderer: %s (%s)\n", props.properties.deviceName, driver.driverName);
    REQUIRE(driver.driverID == VK_DRIVER_ID_MESA_VENUS);
    REQUIRE(props.properties.vendorID == 0x10de);
    vkGetPhysicalDeviceQueueFamilyProperties(gpu, &count, NULL);
    VkQueueFamilyProperties *families = calloc(count, sizeof(*families));
    REQUIRE(families);
    vkGetPhysicalDeviceQueueFamilyProperties(gpu, &count, families);
    uint32_t q = 0;
    while (q < count && !(families[q].queueFlags & VK_QUEUE_GRAPHICS_BIT))
        q++;
    free(families);
    REQUIRE(q < count);
    VkDeviceQueueCreateInfo queue_info = {.sType = VK_STRUCTURE_TYPE_DEVICE_QUEUE_CREATE_INFO,
                                          .queueFamilyIndex = q,
                                          .queueCount = 1,
                                          .pQueuePriorities = &(float){1}};
    VkPhysicalDeviceFeatures features = {.occlusionQueryPrecise = VK_TRUE};
    VkPhysicalDeviceTimelineSemaphoreFeatures timeline = {
        .sType = VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_TIMELINE_SEMAPHORE_FEATURES,
        .timelineSemaphore = VK_TRUE};
    VkDeviceCreateInfo device_info = {.sType = VK_STRUCTURE_TYPE_DEVICE_CREATE_INFO,
                                      .pNext = pairs ? &timeline : NULL,
                                      .queueCreateInfoCount = 1,
                                      .pQueueCreateInfos = &queue_info,
                                      .pEnabledFeatures = &features};
    VkDevice dev;
    CHECK(vkCreateDevice(gpu, &device_info, NULL, &dev));

    VkImageCreateInfo image_info = {.sType = VK_STRUCTURE_TYPE_IMAGE_CREATE_INFO,
                                    .imageType = VK_IMAGE_TYPE_2D,
                                    .format = VK_FORMAT_R8G8B8A8_UNORM,
                                    .extent = {64, 64, 1},
                                    .mipLevels = 1,
                                    .arrayLayers = 1,
                                    .samples = VK_SAMPLE_COUNT_1_BIT,
                                    .usage = VK_IMAGE_USAGE_COLOR_ATTACHMENT_BIT |
                                             VK_IMAGE_USAGE_INPUT_ATTACHMENT_BIT};
    VkImage image;
    CHECK(vkCreateImage(dev, &image_info, NULL, &image));
    VkMemoryRequirements req;
    vkGetImageMemoryRequirements(dev, image, &req);
    VkPhysicalDeviceMemoryProperties memory;
    vkGetPhysicalDeviceMemoryProperties(gpu, &memory);
    uint32_t type = 0;
    while (type < memory.memoryTypeCount &&
           (!(req.memoryTypeBits & (1u << type)) ||
            !(memory.memoryTypes[type].propertyFlags & VK_MEMORY_PROPERTY_DEVICE_LOCAL_BIT)))
        type++;
    REQUIRE(type < memory.memoryTypeCount && req.size <= 4 * 1024 * 1024);
    VkMemoryAllocateInfo allocation = {.sType = VK_STRUCTURE_TYPE_MEMORY_ALLOCATE_INFO,
                                       .allocationSize = req.size,
                                       .memoryTypeIndex = type};
    VkDeviceMemory pixels;
    CHECK(vkAllocateMemory(dev, &allocation, NULL, &pixels));
    CHECK(vkBindImageMemory(dev, image, pixels, 0));
    VkImageViewCreateInfo view_info = {.sType = VK_STRUCTURE_TYPE_IMAGE_VIEW_CREATE_INFO,
                                       .image = image,
                                       .viewType = VK_IMAGE_VIEW_TYPE_2D,
                                       .format = image_info.format,
                                       .subresourceRange = {VK_IMAGE_ASPECT_COLOR_BIT, 0, 1, 0, 1}};
    VkImageView color;
    CHECK(vkCreateImageView(dev, &view_info, NULL, &color));

    // Write a coordinate pattern, then verify every channel in a second subpass.
    VkAttachmentDescription attachment = {.format = image_info.format,
                                          .samples = VK_SAMPLE_COUNT_1_BIT,
                                          .loadOp = VK_ATTACHMENT_LOAD_OP_DONT_CARE,
                                          .storeOp = VK_ATTACHMENT_STORE_OP_DONT_CARE,
                                          .finalLayout = VK_IMAGE_LAYOUT_SHADER_READ_ONLY_OPTIMAL};
    VkAttachmentReference dst = {0, VK_IMAGE_LAYOUT_COLOR_ATTACHMENT_OPTIMAL};
    VkAttachmentReference src = {0, VK_IMAGE_LAYOUT_SHADER_READ_ONLY_OPTIMAL};
    VkSubpassDescription subpasses[] = {{.pipelineBindPoint = VK_PIPELINE_BIND_POINT_GRAPHICS,
                                         .colorAttachmentCount = 1,
                                         .pColorAttachments = &dst},
                                        {.pipelineBindPoint = VK_PIPELINE_BIND_POINT_GRAPHICS,
                                         .inputAttachmentCount = 1,
                                         .pInputAttachments = &src}};
    VkSubpassDependency dependency = {.srcSubpass = 0,
                                      .dstSubpass = 1,
                                      .srcStageMask = VK_PIPELINE_STAGE_COLOR_ATTACHMENT_OUTPUT_BIT,
                                      .dstStageMask = VK_PIPELINE_STAGE_FRAGMENT_SHADER_BIT,
                                      .srcAccessMask = VK_ACCESS_COLOR_ATTACHMENT_WRITE_BIT,
                                      .dstAccessMask = VK_ACCESS_INPUT_ATTACHMENT_READ_BIT,
                                      .dependencyFlags = VK_DEPENDENCY_BY_REGION_BIT};
    VkRenderPassCreateInfo rp = {.sType = VK_STRUCTURE_TYPE_RENDER_PASS_CREATE_INFO,
                                 .attachmentCount = 1,
                                 .pAttachments = &attachment,
                                 .subpassCount = 2,
                                 .pSubpasses = subpasses,
                                 .dependencyCount = 1,
                                 .pDependencies = &dependency};
    VkRenderPass pass;
    CHECK(vkCreateRenderPass(dev, &rp, NULL, &pass));
    VkFramebufferCreateInfo fb = {.sType = VK_STRUCTURE_TYPE_FRAMEBUFFER_CREATE_INFO,
                                  .renderPass = pass,
                                  .attachmentCount = 1,
                                  .pAttachments = &color,
                                  .width = 64,
                                  .height = 64,
                                  .layers = 1};
    VkFramebuffer framebuffer;
    CHECK(vkCreateFramebuffer(dev, &fb, NULL, &framebuffer));

    VkDescriptorSetLayoutBinding binding = {.descriptorType = VK_DESCRIPTOR_TYPE_INPUT_ATTACHMENT,
                                            .descriptorCount = 1,
                                            .stageFlags = VK_SHADER_STAGE_FRAGMENT_BIT};
    VkDescriptorSetLayoutCreateInfo ds_info = {.sType =
                                                   VK_STRUCTURE_TYPE_DESCRIPTOR_SET_LAYOUT_CREATE_INFO,
                                               .bindingCount = 1,
                                               .pBindings = &binding};
    VkDescriptorSetLayout ds_layout;
    CHECK(vkCreateDescriptorSetLayout(dev, &ds_info, NULL, &ds_layout));
    VkDescriptorPoolSize size = {VK_DESCRIPTOR_TYPE_INPUT_ATTACHMENT, 1};
    VkDescriptorPoolCreateInfo dp_info = {.sType = VK_STRUCTURE_TYPE_DESCRIPTOR_POOL_CREATE_INFO,
                                          .maxSets = 1,
                                          .poolSizeCount = 1,
                                          .pPoolSizes = &size};
    VkDescriptorPool descriptors;
    CHECK(vkCreateDescriptorPool(dev, &dp_info, NULL, &descriptors));
    VkDescriptorSetAllocateInfo ds_alloc = {.sType = VK_STRUCTURE_TYPE_DESCRIPTOR_SET_ALLOCATE_INFO,
                                            .descriptorPool = descriptors,
                                            .descriptorSetCount = 1,
                                            .pSetLayouts = &ds_layout};
    VkDescriptorSet set;
    CHECK(vkAllocateDescriptorSets(dev, &ds_alloc, &set));
    VkDescriptorImageInfo input_image = {.imageView = color, .imageLayout = src.layout};
    VkWriteDescriptorSet write = {.sType = VK_STRUCTURE_TYPE_WRITE_DESCRIPTOR_SET,
                                  .dstSet = set,
                                  .descriptorCount = 1,
                                  .descriptorType = binding.descriptorType,
                                  .pImageInfo = &input_image};
    vkUpdateDescriptorSets(dev, 1, &write, 0, NULL);
    VkPushConstantRange range = {VK_SHADER_STAGE_FRAGMENT_BIT, 0, sizeof(uint32_t)};
    VkPipelineLayoutCreateInfo layout_info = {.sType = VK_STRUCTURE_TYPE_PIPELINE_LAYOUT_CREATE_INFO,
                                              .setLayoutCount = 1,
                                              .pSetLayouts = &ds_layout,
                                              .pushConstantRangeCount = 1,
                                              .pPushConstantRanges = &range};
    VkPipelineLayout layout;
    CHECK(vkCreatePipelineLayout(dev, &layout_info, NULL, &layout));
    VkPipelineShaderStageCreateInfo stages[] = {
        {.sType = VK_STRUCTURE_TYPE_PIPELINE_SHADER_STAGE_CREATE_INFO,
         .stage = VK_SHADER_STAGE_VERTEX_BIT,
         .module = shader(dev, vert, sizeof vert),
         .pName = "main"},
        {.sType = VK_STRUCTURE_TYPE_PIPELINE_SHADER_STAGE_CREATE_INFO,
         .stage = VK_SHADER_STAGE_FRAGMENT_BIT,
         .module = shader(dev, frag, sizeof frag),
         .pName = "main"}};
    VkPipelineVertexInputStateCreateInfo input = {
        .sType = VK_STRUCTURE_TYPE_PIPELINE_VERTEX_INPUT_STATE_CREATE_INFO};
    VkPipelineInputAssemblyStateCreateInfo assembly = {
        .sType = VK_STRUCTURE_TYPE_PIPELINE_INPUT_ASSEMBLY_STATE_CREATE_INFO,
        .topology = VK_PRIMITIVE_TOPOLOGY_TRIANGLE_LIST};
    VkViewport viewport = {0, 0, 64, 64, 0, 1};
    VkPipelineViewportStateCreateInfo view = {.sType =
                                                  VK_STRUCTURE_TYPE_PIPELINE_VIEWPORT_STATE_CREATE_INFO,
                                              .viewportCount = 1,
                                              .pViewports = &viewport,
                                              .scissorCount = 1};
    VkPipelineDynamicStateCreateInfo dynamic = {
        .sType = VK_STRUCTURE_TYPE_PIPELINE_DYNAMIC_STATE_CREATE_INFO,
        .dynamicStateCount = 1,
        .pDynamicStates = &(VkDynamicState){VK_DYNAMIC_STATE_SCISSOR}};
    VkPipelineRasterizationStateCreateInfo raster = {
        .sType = VK_STRUCTURE_TYPE_PIPELINE_RASTERIZATION_STATE_CREATE_INFO, .lineWidth = 1};
    VkPipelineMultisampleStateCreateInfo samples = {
        .sType = VK_STRUCTURE_TYPE_PIPELINE_MULTISAMPLE_STATE_CREATE_INFO,
        .rasterizationSamples = VK_SAMPLE_COUNT_1_BIT};
    VkPipelineColorBlendAttachmentState output = {.colorWriteMask = 0xf};
    VkPipelineColorBlendStateCreateInfo blend = {
        .sType = VK_STRUCTURE_TYPE_PIPELINE_COLOR_BLEND_STATE_CREATE_INFO,
        .attachmentCount = 1,
        .pAttachments = &output};
    VkGraphicsPipelineCreateInfo pipeline_info = {.sType =
                                                      VK_STRUCTURE_TYPE_GRAPHICS_PIPELINE_CREATE_INFO,
                                                  .stageCount = 2,
                                                  .pStages = stages,
                                                  .pVertexInputState = &input,
                                                  .pInputAssemblyState = &assembly,
                                                  .pViewportState = &view,
                                                  .pRasterizationState = &raster,
                                                  .pMultisampleState = &samples,
                                                  .pColorBlendState = &blend,
                                                  .pDynamicState = &dynamic,
                                                  .layout = layout,
                                                  .renderPass = pass};
    VkPipeline pipeline;
    CHECK(vkCreateGraphicsPipelines(dev, VK_NULL_HANDLE, 1, &pipeline_info, NULL, &pipeline));

    vkDestroyShaderModule(dev, stages[1].module, NULL);
    stages[1].module = shader(dev, verify, sizeof verify);
    blend.attachmentCount = 0;
    pipeline_info.subpass = 1;
    VkPipeline verifier;
    CHECK(vkCreateGraphicsPipelines(dev, VK_NULL_HANDLE, 1, &pipeline_info, NULL, &verifier));

    VkQueryPoolCreateInfo queries = {.sType = VK_STRUCTURE_TYPE_QUERY_POOL_CREATE_INFO,
                                     .queryType = VK_QUERY_TYPE_OCCLUSION,
                                     .queryCount = 3};
    VkQueryPool query;
    CHECK(vkCreateQueryPool(dev, &queries, NULL, &query));
    VkCommandPoolCreateInfo pool_info = {.sType = VK_STRUCTURE_TYPE_COMMAND_POOL_CREATE_INFO,
                                         .queueFamilyIndex = q};
    VkCommandPool pool;
    CHECK(vkCreateCommandPool(dev, &pool_info, NULL, &pool));
    VkCommandBufferAllocateInfo alloc = {.sType = VK_STRUCTURE_TYPE_COMMAND_BUFFER_ALLOCATE_INFO,
                                         .commandPool = pool,
                                         .commandBufferCount = 1};
    VkCommandBuffer cmd;
    CHECK(vkAllocateCommandBuffers(dev, &alloc, &cmd));
    VkCommandBufferBeginInfo begin = {.sType = VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO};
    CHECK(vkBeginCommandBuffer(cmd, &begin));
    vkCmdResetQueryPool(cmd, query, 0, 3);
    VkRenderPassBeginInfo render = {.sType = VK_STRUCTURE_TYPE_RENDER_PASS_BEGIN_INFO,
                                    .renderPass = pass,
                                    .framebuffer = framebuffer,
                                    .renderArea = {{0, 0}, {64, 64}}};
    vkCmdBeginRenderPass(cmd, &render, VK_SUBPASS_CONTENTS_INLINE);
    vkCmdBindPipeline(cmd, VK_PIPELINE_BIND_POINT_GRAPHICS, pipeline);
    VkRect2D scissors[] = {{{0, 0}, {64, 64}}, {{5, 9}, {31, 13}}};
    vkCmdSetScissor(cmd, 0, 1, &scissors[0]);
    vkCmdDraw(cmd, 3, 1, 0, 0);
    vkCmdNextSubpass(cmd, VK_SUBPASS_CONTENTS_INLINE);
    vkCmdBindPipeline(cmd, VK_PIPELINE_BIND_POINT_GRAPHICS, verifier);
    vkCmdBindDescriptorSets(cmd, VK_PIPELINE_BIND_POINT_GRAPHICS, layout, 0, 1, &set, 0, NULL);
    for (uint32_t i = 0; i < 3; i++) {
        // The negative control must reject every pixel.
        uint32_t bias = i == 2;
        vkCmdPushConstants(cmd, layout, VK_SHADER_STAGE_FRAGMENT_BIT, 0, sizeof bias, &bias);
        vkCmdSetScissor(cmd, 0, 1, &scissors[i % 2]);
        vkCmdBeginQuery(cmd, query, i, VK_QUERY_CONTROL_PRECISE_BIT);
        vkCmdDraw(cmd, 3, 1, 0, 0);
        vkCmdEndQuery(cmd, query, i);
    }
    vkCmdEndRenderPass(cmd);
    CHECK(vkEndCommandBuffer(cmd));
    VkQueue queue;
    vkGetDeviceQueue(dev, q, 0, &queue);
    VkSubmitInfo submit = {
        .sType = VK_STRUCTURE_TYPE_SUBMIT_INFO, .commandBufferCount = 1, .pCommandBuffers = &cmd};
    VkFenceCreateInfo fence_info = {.sType = VK_STRUCTURE_TYPE_FENCE_CREATE_INFO};
    VkFence fence;
    CHECK(vkCreateFence(dev, &fence_info, NULL, &fence));
    CHECK(vkQueueSubmit(queue, 1, &submit, fence));
    CHECK(vkWaitForFences(dev, 1, &fence, VK_TRUE, 5000000000ULL));
    uint32_t counts[3] = {0};
    CHECK(vkGetQueryPoolResults(dev, query, 0, 3, sizeof counts, counts, sizeof counts[0],
                                VK_QUERY_RESULT_WAIT_BIT));
    printf("Matching pixels: %u, clipped: %u, negative control: %u\n", counts[0], counts[1], counts[2]);
    REQUIRE(counts[0] == 64 * 64 && counts[1] == 31 * 13 && counts[2] == 0);
    if (pairs) {
        CHECK(vkResetFences(dev, 1, &fence));
        CHECK(vkResetCommandPool(dev, pool, 0));
        mapped_copy(dev, &memory, cmd, queue, fence, pairs, peer);
    }
    vkDestroyFence(dev, fence, NULL);
    vkDestroyCommandPool(dev, pool, NULL);
    vkDestroyQueryPool(dev, query, NULL);
    vkDestroyPipeline(dev, verifier, NULL);
    vkDestroyPipeline(dev, pipeline, NULL);
    for (int i = 0; i < 2; i++)
        vkDestroyShaderModule(dev, stages[i].module, NULL);
    vkDestroyPipelineLayout(dev, layout, NULL);
    vkDestroyFramebuffer(dev, framebuffer, NULL);
    vkDestroyRenderPass(dev, pass, NULL);
    vkDestroyDescriptorPool(dev, descriptors, NULL);
    vkDestroyDescriptorSetLayout(dev, ds_layout, NULL);
    vkDestroyImageView(dev, color, NULL);
    vkDestroyImage(dev, image, NULL);
    vkFreeMemory(dev, pixels, NULL);
    vkDestroyDevice(dev, NULL);
    vkDestroyInstance(instance, NULL);
    return 0;
}
