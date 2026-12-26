// Standalone Linux host diagnostic. Select one hardware ICD with VK_DRIVER_FILES.
// This checks one coherent buffer, not guest mapping, scanout or migration.
// From the repository root on Ubuntu arm64 with the Vulkan loader installed:
//   src=$PWD/worker/gpu/tests/venus.c
//   cd "$(mktemp -d)"
//   apt download libvulkan-dev libvirglrenderer-dev libvirglrenderer1
//   for f in *.deb; do dpkg-deb -x "$f" .; done
//   lib=$PWD/usr/lib/aarch64-linux-gnu
//   cc -std=c11 -Wall -Wextra -Werror -Iusr/include "$src" -L"$lib" -lvirglrenderer -l:libvulkan.so.1 -o probe
//   VK_DRIVER_FILES=/usr/share/vulkan/icd.d/nvidia_icd.json LD_LIBRARY_PATH="$lib" ./probe
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <virgl/virglrenderer.h>
#include <vulkan/vulkan.h>

#define CHECK(call) do { VkResult r = (call); if (r != VK_SUCCESS) { \
    fprintf(stderr, "%s failed (%d)\n", #call, r); exit(1); } } while (0)
#define REQUIRE(test) do { if (!(test)) { \
    fprintf(stderr, "failed: %s\n", #test); exit(1); } } while (0)

int main(void) {
    uint32_t version, size;
    virgl_renderer_get_cap_set(4, &version, &size); // VIRTIO_GPU_CAPSET_VENUS
    printf("Venus capset version %u, %u bytes\n", version, size);

    VkApplicationInfo app = {.sType = VK_STRUCTURE_TYPE_APPLICATION_INFO,
                             .apiVersion = VK_API_VERSION_1_1};
    VkInstanceCreateInfo ci = {.sType = VK_STRUCTURE_TYPE_INSTANCE_CREATE_INFO,
                               .pApplicationInfo = &app};
    VkInstance instance;
    CHECK(vkCreateInstance(&ci, NULL, &instance));
    uint32_t count = 1;
    VkPhysicalDevice gpu;
    CHECK(vkEnumeratePhysicalDevices(instance, &count, &gpu));
    REQUIRE(count == 1);
    VkPhysicalDeviceProperties props;
    vkGetPhysicalDeviceProperties(gpu, &props);
    printf("%s driver %#x\n", props.deviceName, props.driverVersion);
    REQUIRE(props.deviceType == VK_PHYSICAL_DEVICE_TYPE_DISCRETE_GPU ||
            props.deviceType == VK_PHYSICAL_DEVICE_TYPE_INTEGRATED_GPU);

    CHECK(vkEnumerateDeviceExtensionProperties(gpu, NULL, &count, NULL));
    VkExtensionProperties *ext = calloc(count, sizeof(*ext));
    REQUIRE(ext);
    CHECK(vkEnumerateDeviceExtensionProperties(gpu, NULL, &count, ext));
    int dma = 0;
    for (uint32_t i = 0; i < count; i++)
        dma |= !strcmp(ext[i].extensionName, VK_EXT_EXTERNAL_MEMORY_DMA_BUF_EXTENSION_NAME);
    free(ext);
    printf("DMA-BUF extension %s\n", dma ? "yes" : "no");

    const VkExternalMemoryHandleTypeFlagBits opaque = VK_EXTERNAL_MEMORY_HANDLE_TYPE_OPAQUE_FD_BIT;
    VkPhysicalDeviceExternalBufferInfo bi = {
        .sType = VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_EXTERNAL_BUFFER_INFO,
        .usage = VK_BUFFER_USAGE_TRANSFER_DST_BIT, .handleType = opaque};
    VkExternalBufferProperties bp = {.sType = VK_STRUCTURE_TYPE_EXTERNAL_BUFFER_PROPERTIES};
    vkGetPhysicalDeviceExternalBufferProperties(gpu, &bi, &bp);
    VkPhysicalDeviceExternalFenceInfo fi = {
        .sType = VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_EXTERNAL_FENCE_INFO,
        .handleType = VK_EXTERNAL_FENCE_HANDLE_TYPE_SYNC_FD_BIT};
    VkExternalFenceProperties fp = {.sType = VK_STRUCTURE_TYPE_EXTERNAL_FENCE_PROPERTIES};
    vkGetPhysicalDeviceExternalFenceProperties(gpu, &fi, &fp);
    VkPhysicalDeviceExternalSemaphoreInfo si = {
        .sType = VK_STRUCTURE_TYPE_PHYSICAL_DEVICE_EXTERNAL_SEMAPHORE_INFO,
        .handleType = VK_EXTERNAL_SEMAPHORE_HANDLE_TYPE_SYNC_FD_BIT};
    VkExternalSemaphoreProperties sp = {.sType = VK_STRUCTURE_TYPE_EXTERNAL_SEMAPHORE_PROPERTIES};
    vkGetPhysicalDeviceExternalSemaphoreProperties(gpu, &si, &sp);
    printf("opaque buffer features %#x, sync FD fence %#x semaphore %#x\n",
           bp.externalMemoryProperties.externalMemoryFeatures,
           fp.externalFenceFeatures, sp.externalSemaphoreFeatures);
    const VkExternalMemoryFeatureFlags both = VK_EXTERNAL_MEMORY_FEATURE_IMPORTABLE_BIT |
                                             VK_EXTERNAL_MEMORY_FEATURE_EXPORTABLE_BIT;
    REQUIRE(bp.externalMemoryProperties.externalMemoryFeatures == both);

    vkGetPhysicalDeviceQueueFamilyProperties(gpu, &count, NULL);
    VkQueueFamilyProperties *families = calloc(count, sizeof(*families));
    REQUIRE(families);
    vkGetPhysicalDeviceQueueFamilyProperties(gpu, &count, families);
    uint32_t q = 0;
    while (q < count && !(families[q].queueFlags & VK_QUEUE_GRAPHICS_BIT)) q++;
    free(families);
    REQUIRE(q < count);
    VkDeviceQueueCreateInfo queue = {.sType = VK_STRUCTURE_TYPE_DEVICE_QUEUE_CREATE_INFO,
        .queueFamilyIndex = q, .queueCount = 1, .pQueuePriorities = &(float){1}};
    const char *extensions[] = {VK_KHR_EXTERNAL_MEMORY_FD_EXTENSION_NAME};
    VkDeviceCreateInfo device = {.sType = VK_STRUCTURE_TYPE_DEVICE_CREATE_INFO,
        .queueCreateInfoCount = 1, .pQueueCreateInfos = &queue,
        .enabledExtensionCount = 1, .ppEnabledExtensionNames = extensions};
    VkDevice src, dst;
    CHECK(vkCreateDevice(gpu, &device, NULL, &src));
    CHECK(vkCreateDevice(gpu, &device, NULL, &dst));
    VkExternalMemoryBufferCreateInfo external = {
        .sType = VK_STRUCTURE_TYPE_EXTERNAL_MEMORY_BUFFER_CREATE_INFO, .handleTypes = opaque};
    VkBufferCreateInfo buffer = {.sType = VK_STRUCTURE_TYPE_BUFFER_CREATE_INFO,
        .pNext = &external, .size = 4096, .usage = bi.usage};
    VkBuffer buf;
    CHECK(vkCreateBuffer(src, &buffer, NULL, &buf));
    VkMemoryRequirements req;
    vkGetBufferMemoryRequirements(src, buf, &req);
    VkPhysicalDeviceMemoryProperties mem;
    vkGetPhysicalDeviceMemoryProperties(gpu, &mem);
    const VkMemoryPropertyFlags flags = VK_MEMORY_PROPERTY_HOST_VISIBLE_BIT |
                                        VK_MEMORY_PROPERTY_HOST_COHERENT_BIT;
    uint32_t i = 0;
    while (i < mem.memoryTypeCount && (!(req.memoryTypeBits & (1u << i)) ||
           (mem.memoryTypes[i].propertyFlags & flags) != flags)) i++;
    REQUIRE(i < mem.memoryTypeCount && req.size <= 1024 * 1024);
    VkExportMemoryAllocateInfo out = {.sType = VK_STRUCTURE_TYPE_EXPORT_MEMORY_ALLOCATE_INFO,
                                      .handleTypes = opaque};
    VkMemoryAllocateInfo alloc = {.sType = VK_STRUCTURE_TYPE_MEMORY_ALLOCATE_INFO,
        .pNext = &out, .allocationSize = req.size, .memoryTypeIndex = i};
    VkDeviceMemory a, b;
    CHECK(vkAllocateMemory(src, &alloc, NULL, &a));
    CHECK(vkBindBufferMemory(src, buf, a, 0));
    VkMemoryGetFdInfoKHR get = {.sType = VK_STRUCTURE_TYPE_MEMORY_GET_FD_INFO_KHR,
                                .memory = a, .handleType = opaque};
    VkImportMemoryFdInfoKHR in = {.sType = VK_STRUCTURE_TYPE_IMPORT_MEMORY_FD_INFO_KHR,
                                  .handleType = opaque};
    PFN_vkGetMemoryFdKHR export_fd = (PFN_vkGetMemoryFdKHR)vkGetDeviceProcAddr(src, "vkGetMemoryFdKHR");
    REQUIRE(export_fd);
    CHECK(export_fd(src, &get, &in.fd));
    alloc.pNext = &in;
    CHECK(vkAllocateMemory(dst, &alloc, NULL, &b)); // consumes fd
    void *map;
    CHECK(vkMapMemory(dst, b, 0, VK_WHOLE_SIZE, 0, &map));
    memset(map, 0, buffer.size);

    VkCommandPoolCreateInfo pool_info = {.sType = VK_STRUCTURE_TYPE_COMMAND_POOL_CREATE_INFO,
                                         .queueFamilyIndex = q};
    VkCommandPool pool;
    CHECK(vkCreateCommandPool(src, &pool_info, NULL, &pool));
    VkCommandBufferAllocateInfo cmd_info = {.sType = VK_STRUCTURE_TYPE_COMMAND_BUFFER_ALLOCATE_INFO,
        .commandPool = pool, .commandBufferCount = 1};
    VkCommandBuffer cmd;
    CHECK(vkAllocateCommandBuffers(src, &cmd_info, &cmd));
    VkCommandBufferBeginInfo begin = {.sType = VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO};
    CHECK(vkBeginCommandBuffer(cmd, &begin));
    vkCmdFillBuffer(cmd, buf, 0, buffer.size, 0x12345678);
    VkMemoryBarrier barrier = {.sType = VK_STRUCTURE_TYPE_MEMORY_BARRIER,
        .srcAccessMask = VK_ACCESS_TRANSFER_WRITE_BIT, .dstAccessMask = VK_ACCESS_HOST_READ_BIT};
    vkCmdPipelineBarrier(cmd, VK_PIPELINE_STAGE_TRANSFER_BIT, VK_PIPELINE_STAGE_HOST_BIT,
                         0, 1, &barrier, 0, NULL, 0, NULL);
    CHECK(vkEndCommandBuffer(cmd));
    VkQueue work;
    vkGetDeviceQueue(src, q, 0, &work);
    VkSubmitInfo submit = {.sType = VK_STRUCTURE_TYPE_SUBMIT_INFO,
                           .commandBufferCount = 1, .pCommandBuffers = &cmd};
    VkFenceCreateInfo fence_info = {.sType = VK_STRUCTURE_TYPE_FENCE_CREATE_INFO};
    VkFence fence;
    CHECK(vkCreateFence(src, &fence_info, NULL, &fence));
    CHECK(vkQueueSubmit(work, 1, &submit, fence));
    CHECK(vkWaitForFences(src, 1, &fence, VK_TRUE, 5000000000ULL));
    for (size_t j = 0; j < buffer.size / 4; j++)
        REQUIRE(((uint32_t *)map)[j] == 0x12345678);
    printf("GPU fill verified through imported coherent memory type %u\n", i);
    vkDestroyFence(src, fence, NULL);
    vkDestroyCommandPool(src, pool, NULL);
    vkUnmapMemory(dst, b);
    vkFreeMemory(dst, b, NULL);
    vkDestroyBuffer(src, buf, NULL);
    vkFreeMemory(src, a, NULL);
    vkDestroyDevice(dst, NULL);
    vkDestroyDevice(src, NULL);
    vkDestroyInstance(instance, NULL);
    return size ? 0 : 1;
}
