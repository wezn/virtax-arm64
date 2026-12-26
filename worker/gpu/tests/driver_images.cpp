// Optional arguments are real nvcc PTX, CUBIN and fatbin files. Check
// complete byte-for-byte staging with the same loaders used by libcuda.
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "../guest/driver_images.hpp"
#include <cassert>
#include <sys/mman.h>

using namespace vx;
using namespace vx::guest;

namespace {
void invalid(const void *image) {
  try {
    ModuleImage::memory(image);
    assert(false && "bad image accepted");
  } catch (CUresult status) {
    assert(status == CUDA_ERROR_INVALID_IMAGE);
  }
}

void containers() {
  Elf64_Ehdr header{};
  memcpy(header.e_ident, ELFMAG, SELFMAG);
  header.e_ident[EI_CLASS] = ELFCLASS64;
  header.e_ident[EI_DATA] = ELFDATA2LSB;
  header.e_machine = EM_CUDA;
  header.e_ehsize = sizeof header;
  header.e_shoff = sizeof header;
  header.e_shnum = 2;
  header.e_shentsize = sizeof(Elf64_Shdr);
  header.e_phoff = header.e_shoff + header.e_shentsize * header.e_shnum;
  header.e_phnum = 1;
  header.e_phentsize = sizeof(Elf64_Phdr);
  Elf64_Shdr section{};
  section.sh_type = SHT_NOBITS;
  section.sh_size = MaxMessage;
  Elf64_Phdr program{};
  program.p_type = PT_LOAD;
  program.p_offset = header.e_phoff + header.e_phentsize;
  program.p_filesz = 13;
  Bytes bytes(program.p_offset + program.p_filesz);
  memcpy(bytes.data(), &header, sizeof header);
  memcpy(bytes.data() + header.e_shoff + header.e_shentsize, &section, sizeof section);
  memcpy(bytes.data() + header.e_phoff, &program, sizeof program);
  bytes.back() = 67;
  assert(ModuleImage::memory(bytes.data()) == bytes);
  program.p_offset = UINT64_MAX;
  memcpy(bytes.data() + header.e_phoff, &program, sizeof program);
  invalid(bytes.data());
  header.e_shoff = UINT64_MAX;
  invalid(&header);

  Packet fat;
  fat.u(0xba55ed50).u(0x100001).put(4).u(12);
  __fatBinC_Wrapper_t wrapper{FATBINC_MAGIC, FATBINC_VERSION,
                             reinterpret_cast<const unsigned long long *>(fat.data.data()),
                             nullptr};
  assert(ModuleImage::memory(fat.data.data(), true) == fat.data);
  assert(ModuleImage::memory(&wrapper, true) == fat.data);
  memset(fat.data.data() + 8, 255, 8);
  invalid(&wrapper);
  wrapper.data = nullptr;
  invalid(&wrapper);
}

void guardPage() {
  size_t page = sysconf(_SC_PAGESIZE);
  auto *data = static_cast<Byte *>(mmap(nullptr, 2 * page, PROT_READ | PROT_WRITE,
                                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
  assert(data != MAP_FAILED && mprotect(data + page, page, PROT_NONE) == 0);
  constexpr char ptx[] = ".version 8.0\n.target sm_80\n.address_size 64\n";
  auto *start = data + page - sizeof ptx;
  memcpy(start, ptx, sizeof ptx);
  auto staged = ModuleImage::memory(start);
  assert(staged.size() == sizeof ptx && !memcmp(staged.data(), ptx, sizeof ptx));
  data[page - 1] = ' ';
  invalid(start);
  invalid(data + page);
  assert(munmap(data, 2 * page) == 0);
}

void generated(const char *path) {
  std::ifstream stream(path, std::ios::binary);
  assert(stream);
  Bytes bytes(std::istreambuf_iterator<char>(stream), {});
  std::string_view name(path);
  if (name.ends_with(".ptx") && !bytes.empty() && bytes.back())
    bytes.push_back(0);
  assert(ModuleImage::file(path) == bytes);
  assert(ModuleImage::memory(bytes.data()) == bytes);
  if (name.ends_with(".fatbin")) {
    __fatBinC_Wrapper_t wrapper{FATBINC_MAGIC, FATBINC_VERSION,
                               reinterpret_cast<const unsigned long long *>(bytes.data()),
                               nullptr};
    assert(ModuleImage::memory(&wrapper, true) == bytes);
  }
}
} // namespace

int main(int argc, char **argv) {
  containers();
  guardPage();
  for (int i = 1; i < argc; ++i)
    generated(argv[i]);
}
