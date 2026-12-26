#pragma once
#include "driver_internal.hpp"
#include <algorithm>
#include <elf.h>
#include <fatbinary_section.h>
#include <fstream>

namespace vx::guest {
// cuModuleLoadData has no length argument. Decode only the outer container,
// bound every offset before reading, and stage the actual bytes once. A
// wrapper is a guest-side object and must never travel over the wire.
class ModuleImage {
  static constexpr u32 fatMagic = 0xba55ed50;
  struct FatHeader {
    u32 magic;
    uint16_t version, headerSize;
    u64 dataSize;
  };
  static_assert(sizeof(FatHeader) == 16);

  uintptr_t source;
  size_t limit;
  Bytes bytes;

  static void check(bool condition) { require(condition, CUDA_ERROR_INVALID_IMAGE); }

  void ensure(size_t end) {
    size_t start = bytes.size();
    if (end <= start)
      return;
    check(end <= limit && end <= UINTPTR_MAX - source);
    bytes.resize(end);
    copyHost(bytes.data() + start, reinterpret_cast<const void *>(source + start),
             end - start, CUDA_ERROR_INVALID_IMAGE);
  }

  template <class T> T read(size_t offset = 0) {
    check(offset <= limit && sizeof(T) <= limit - offset);
    ensure(offset + sizeof(T));
    T value;
    memcpy(&value, bytes.data() + offset, sizeof value);
    return value;
  }

  template <class Header, class Section, class Program> void cubin() {
    auto h = read<Header>();
    check(h.e_machine == EM_CUDA && h.e_ident[EI_DATA] == ELFDATA2LSB &&
          h.e_ehsize == sizeof(Header) && h.e_shnum && h.e_shentsize == sizeof(Section) &&
          (!h.e_phnum || h.e_phentsize == sizeof(Program)));
    // nvcc may place the program table after the section table. Neither
    // table necessarily follows all file-backed sections and segments.
    size_t extent = sizeof(Header);
    auto include = [&](u64 offset, u64 size) {
      check(offset <= limit && size <= limit - offset);
      extent = std::max<size_t>(extent, offset + size);
    };
    include(h.e_shoff, h.e_shnum * sizeof(Section));
    if (h.e_phnum)
      include(h.e_phoff, h.e_phnum * sizeof(Program));
    ensure(extent);
    for (size_t i = 0; i < h.e_shnum; ++i) {
      auto s = read<Section>(h.e_shoff + i * sizeof(Section));
      if (s.sh_type != SHT_NOBITS && s.sh_type != SHT_NULL && s.sh_size)
        include(s.sh_offset, s.sh_size);
    }
    for (size_t i = 0; i < h.e_phnum; ++i) {
      auto p = read<Program>(h.e_phoff + i * sizeof(Program));
      if (p.p_type != PT_NULL && p.p_filesz)
        include(p.p_offset, p.p_filesz);
    }
    ensure(extent);
    bytes.resize(extent);
  }

  void fatbin() {
    auto header = read<FatHeader>();
    check(header.magic == fatMagic && header.version == 1 &&
          header.headerSize >= sizeof header && header.headerSize <= limit &&
          header.dataSize && header.dataSize <= limit - header.headerSize);
    auto n = header.headerSize + header.dataSize;
    ensure(n);
    bytes.resize(n);
  }

  void ptx(bool file) {
    // A PTX string can end at the very last byte of a readable page.
    size_t offset = 0;
    while (true) {
      auto start = bytes.begin() + offset;
      auto end = std::find(start, bytes.end(), 0);
      if (end != bytes.end()) {
        check(end != bytes.begin());
        bytes.resize(end - bytes.begin() + 1);
        return;
      }
      offset = bytes.size();
      if (file) {
        check(offset && offset < MaxMessage);
        bytes.push_back(0);
        return;
      }
      check(offset < limit);
      // 4 KiB also divides the larger page sizes supported on aarch64.
      size_t n = 4096 - ((source + offset) & 4095);
      ensure(std::min(limit, offset + n));
    }
  }

  Bytes decode(bool file, bool fatOnly) {
    auto magic = read<u32>();
    if (magic == FATBINC_MAGIC) {
      check(!file);
      auto wrapper = read<__fatBinC_Wrapper_t>();
      check(wrapper.data && (wrapper.version == FATBINC_VERSION ||
                             wrapper.version == FATBINC_LINK_VERSION));
      source = reinterpret_cast<uintptr_t>(wrapper.data);
      bytes.clear();
      fatbin();
    } else if (magic == fatMagic) {
      fatbin();
    } else {
      check(!fatOnly);
      if (!memcmp(&magic, ELFMAG, SELFMAG)) {
        auto type = read<Byte>(EI_CLASS);
        if (type == ELFCLASS64)
          cubin<Elf64_Ehdr, Elf64_Shdr, Elf64_Phdr>();
        else if (type == ELFCLASS32)
          cubin<Elf32_Ehdr, Elf32_Shdr, Elf32_Phdr>();
        else
          throw CUDA_ERROR_INVALID_IMAGE;
      } else {
        ptx(file);
      }
    }
    return std::move(bytes);
  }

public:
  static Bytes memory(const void *image, bool fatOnly = false) {
    require(image);
    ModuleImage input;
    input.source = reinterpret_cast<uintptr_t>(image);
    input.limit = MaxMessage;
    return input.decode(false, fatOnly);
  }

  static Bytes file(const char *name) {
    require(name);
    std::ifstream stream(name, std::ios::binary | std::ios::ate);
    require(stream.is_open(), CUDA_ERROR_FILE_NOT_FOUND);
    std::streamoff size = stream.tellg();
    check(size > 0 && size <= MaxMessage);
    ModuleImage input;
    input.source = 0;
    input.limit = size;
    input.bytes.resize(size);
    check(bool(stream.seekg(0).read(reinterpret_cast<char *>(input.bytes.data()), size)));
    return input.decode(true, false);
  }
};
} // namespace vx::guest
