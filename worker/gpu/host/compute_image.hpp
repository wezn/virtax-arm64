#pragma once
#include "../wire.hpp"
#include <algorithm>
#include <cuda.h>
#include <elf.h>
#include <map>
#include <set>
#include <zstd.h>

// Finds the native code in a guest module image and moves its global variables
// into session memory.
//
// Left alone, the driver places globals at an address depending on everything
// loaded before, so a restored program would hold dangling pointers to them.
// Here global symbols become undefined in the cubin, and the driver's dynamic
// linker binds them to addresses we choose (CU_JIT_GLOBAL_SYMBOL_ADDRESSES).
// Memory then saves, shares and copies globals on write like any allocation,
// including those that only kernels know about.
//
// Constants live in a hardware bank that cannot move. The guest gets an alias
// in session memory instead, which is copied to the bank before a launch.
namespace vx {
constexpr u64 MaxImage = 1ULL << 30; // one decompressed cubin or PTX file

inline void image(bool ok, CUresult error = CUDA_ERROR_INVALID_IMAGE) {
  if (!ok)
    throw error;
}
template <class T> T load(View data, u64 offset) {
  image(offset <= data.size() && sizeof(T) <= data.size() - offset);
  T value;
  memcpy(&value, data.data() + offset, sizeof value);
  return value;
}
inline View part(View data, u64 offset, u64 size) {
  image(offset <= data.size() && size <= data.size() - offset);
  return data.subspan(offset, size);
}

// One LZ4 block, the older nvcc compression.
inline Bytes unlz4(View in, u64 size) {
  Bytes out;
  out.reserve(size);
  size_t at = 0;
  auto byte = [&] {
    image(at < in.size());
    return in[at++];
  };
  auto length = [&](size_t n) {
    if (n == 15)
      for (Byte more = 255; more == 255; n += more)
        more = byte();
    return n;
  };
  while (at < in.size()) {
    Byte token = byte();
    size_t count = length(token >> 4);
    auto literals = part(in, at, count);
    image(literals.size() <= size - out.size());
    out.insert(out.end(), literals.begin(), literals.end());
    at += literals.size();
    if (at == in.size())
      break;
    size_t distance = byte();
    distance |= size_t(byte()) << 8;
    size_t n = length(token & 15) + 4;
    image(distance && distance <= out.size() && n <= size - out.size());
    while (n--)
      out.push_back(out[out.size() - distance]); // may overlap its own output
  }
  image(out.size() == size);
  return out;
}

struct Candidate {
  bool ptx;
  u32 arch;
  u64 flags, size;
  View payload;

  Bytes expand() const {
    Bytes out;
    if (flags & 0xa000) {
      image(size && size <= MaxImage);
      if (flags & 0x2000) {
        out = unlz4(payload, size);
      } else {
        out.resize(size);
        image(ZSTD_decompress(out.data(), size, payload.data(), payload.size()) == size);
      }
    } else {
      out.assign(payload.begin(), payload.end());
    }
    if (ptx && (out.empty() || out.back()))
      out.push_back(0);
    return out;
  }
};

// Usable images in order of preference: native code for this GPU, then for an
// earlier one of its generation, then the newest PTX.
inline std::vector<Candidate> candidates(View data, u32 arch) {
  constexpr u32 fatbin = 0xba55ed50;
  image(!data.empty());
  if (data.size() < 4 || load<u32>(data, 0) != fatbin) {
    bool elf = data.size() >= SELFMAG && !memcmp(data.data(), ELFMAG, SELFMAG);
    return {{!elf, arch, 0, data.size(), data}};
  }
  std::vector<Candidate> found;
  auto entries = part(data, load<uint16_t>(data, 6), load<u64>(data, 8));
  while (!entries.empty()) {
    auto kind = load<uint16_t>(entries, 0);
    u64 header = load<u32>(entries, 4), padded = load<u64>(entries, 8);
    u64 compressed = load<u32>(entries, 16), flags = load<u64>(entries, 40);
    image(header >= 64);
    auto payload = part(entries, header, padded);
    if (flags & 0xa000)
      payload = part(payload, 0, compressed);
    Candidate c{kind == 1, load<u32>(entries, 28), flags, load<u64>(entries, 56), payload};
    if (c.arch <= arch && (kind == 1 || (kind == 2 && c.arch / 10 == arch / 10)))
      found.push_back(c);
    entries = entries.subspan(header + padded);
  }
  image(!found.empty(), CUDA_ERROR_NO_BINARY_FOR_GPU);
  std::stable_sort(found.begin(), found.end(), [](auto &a, auto &b) {
    return std::pair(!a.ptx, a.arch) > std::pair(!b.ptx, b.arch);
  });
  return found;
}

struct Symbol {
  u64 offset, bytes; // in the module's block of session memory
  bool constant;
};

class Cubin {
  struct Fixup {
    u64 at, value; // block offsets
  };
  struct Placed {
    u64 file, size, offset;
    bool constant, stored;
  };
  std::map<u32, Placed> sections;
  std::vector<Fixup> fixups;
  std::vector<u64> moved; // file offsets of global symbols

  void obstruct(const char *why) {
    if (obstacle.empty())
      obstacle = why;
  }

public:
  Bytes data;
  std::map<std::string, Symbol> symbols;
  u64 bytes = 0, align = 512;
  // Why this module's state cannot be moved or saved, if so.
  std::string obstacle;
  bool heap = false;            // kernels can call malloc
  bool constantPointers = false; // kernels can form the address of a constant

  explicit Cubin(Bytes elf, bool scan = true) : data(std::move(elf)) {
    auto h = load<Elf64_Ehdr>(data, 0);
    image(!memcmp(h.e_ident, ELFMAG, SELFMAG) && h.e_ident[EI_DATA] == ELFDATA2LSB &&
          h.e_machine == EM_CUDA);
    image(h.e_ident[EI_CLASS] == ELFCLASS64, CUDA_ERROR_NOT_SUPPORTED);
    image(h.e_shentsize == sizeof(Elf64_Shdr) && h.e_shstrndx < h.e_shnum);
    std::vector<Elf64_Shdr> all;
    for (u32 i = 0; i < h.e_shnum; ++i)
      all.push_back(load<Elf64_Shdr>(part(data, h.e_shoff, u64(h.e_shnum) * sizeof(Elf64_Shdr)),
                                     i * sizeof(Elf64_Shdr)));
    auto content = [&](const Elf64_Shdr &s) { return part(data, s.sh_offset, s.sh_size); };
    auto text = [&](const Elf64_Shdr &strings, u64 offset) {
      auto s = content(strings);
      image(offset < s.size());
      auto end = std::find(s.begin() + offset, s.end(), 0);
      image(end != s.end());
      return std::string(s.begin() + offset, end);
    };

    std::vector<std::string> names;
    for (u32 i = 0; i < all.size(); ++i) {
      auto &s = all[i];
      names.push_back(text(all[h.e_shstrndx], s.sh_name));
      auto &name = names.back();
      bool constant = name == ".nv.constant3";
      if ((!constant && name != ".nv.global" && name != ".nv.global.init") || !s.sh_size)
        continue;
      bool stored = s.sh_type != SHT_NOBITS;
      u64 a = std::max<u64>(s.sh_addralign, 1);
      image(std::has_single_bit(a) && a <= MiB && s.sh_size <= Arena);
      if (stored)
        content(s);
      align = std::max(align, a);
      bytes = (bytes + a - 1) & ~(a - 1);
      sections[i] = {s.sh_offset, s.sh_size, bytes, constant, stored};
      bytes += s.sh_size;
    }

    u32 table = std::find_if(all.begin(), all.end(),
                             [](auto &s) { return s.sh_type == SHT_SYMTAB; }) - all.begin();
    image(table < all.size() && all[table].sh_link < all.size() &&
          all[table].sh_entsize == sizeof(Elf64_Sym));
    auto symtab = content(all[table]);
    const auto &strings = all[all[table].sh_link];
    for (u64 at = 0; at < symtab.size(); at += sizeof(Elf64_Sym)) {
      auto s = load<Elf64_Sym>(symtab, at);
      u32 type = ELF64_ST_TYPE(s.st_info);
      // STT_CUDA_TEXTURE, SURFACE and SAMPLER references need APIs the
      // protocol does not have. So does a host view of managed memory.
      image(type < 10 || type > 12, CUDA_ERROR_NOT_SUPPORTED);
      if (type == STT_FUNC && s.st_shndx == SHN_UNDEF) {
        auto name = text(strings, s.st_name);
        heap |= name == "malloc" || name == "free";
      }
      if (type != STT_OBJECT || s.st_shndx == SHN_UNDEF)
        continue;
      if (s.st_shndx >= all.size()) {
        obstruct("a global in a special section");
        continue;
      }
      auto it = sections.find(s.st_shndx);
      if (it == sections.end()) {
        auto &name = names[s.st_shndx];
        constexpr u64 variable = SHF_WRITE | SHF_ALLOC;
        if ((all[s.st_shndx].sh_flags & variable) == variable &&
            !name.starts_with(".nv.shared") && !name.starts_with(".nv.local"))
          obstruct("a global in an unknown section");
        continue;
      }
      auto &section = it->second;
      image(!(s.st_other & 4) || section.constant, CUDA_ERROR_NOT_SUPPORTED); // managed
      image(s.st_value <= section.size && s.st_size <= section.size - s.st_value);
      Symbol symbol{section.offset + s.st_value, s.st_size, section.constant};
      if (!symbols.emplace(text(strings, s.st_name), symbol).second)
        obstruct("globals of the same name");
      if (!section.constant)
        moved.push_back(all[table].sh_offset + at);
    }

    for (auto &s : all) {
      if (s.sh_type != SHT_RELA && s.sh_type != SHT_REL)
        continue;
      image(s.sh_info < all.size());
      if (!(all[s.sh_info].sh_flags & SHF_ALLOC))
        continue; // debug information
      const bool rela = s.sh_type == SHT_RELA;
      const u64 step = rela ? sizeof(Elf64_Rela) : sizeof(Elf64_Rel);
      image(s.sh_link == table && s.sh_entsize == step);
      auto target = sections.find(s.sh_info);
      auto entries = content(s);
      for (u64 at = 0; at < entries.size(); at += step) {
        auto r = load<Elf64_Rel>(entries, at);
        u64 index = ELF64_R_SYM(r.r_info), kind = ELF64_R_TYPE(r.r_info);
        auto symbol = load<Elf64_Sym>(symtab, index * sizeof(Elf64_Sym));
        auto source = sections.find(symbol.st_shndx);
        if (target == sections.end()) {
          // Separately compiled code (-rdc=true) can keep the address of a
          // function, and code moves. Whole programs use table indices. Calls
          // (R_CUDA_ABS47_34) and return addresses are transient.
          u64 addend = rela ? load<u64>(entries, at + sizeof r) : 0;
          if (ELF64_ST_TYPE(symbol.st_info) == STT_FUNC && symbol.st_shndx != SHN_UNDEF &&
              kind != 0x4b && !addend)
            obstruct("kernels that take the address of a function");
          if (source != sections.end() && source->second.constant)
            constantPointers = true;
          else if (source != sections.end() && ELF64_ST_TYPE(symbol.st_info) == STT_SECTION)
            obstruct("code that refers to a whole data section");
          continue;
        }
        // R_CUDA_64 and R_CUDA_G64. Vtables and function tables hold plain
        // indices, not relocated code addresses.
        if (source == sections.end() || (kind != 2 && kind != 4)) {
          obstruct("an initializer that refers to device code");
          continue;
        }
        auto &section = target->second;
        image(section.stored && section.size >= 8 && r.r_offset <= section.size - 8);
        u64 addend = rela ? load<u64>(entries, at + sizeof r)
                          : load<u64>(data, section.file + r.r_offset);
        fixups.push_back({section.offset + r.r_offset,
                          source->second.offset + symbol.st_value + addend});
      }
    }
    if (scan)
      scanConstants(all, names);
  }

  // The first bytes of the block at base.
  Bytes contents(u64 base) const {
    Bytes out(bytes);
    for (auto &[_, s] : sections)
      if (s.stored)
        memcpy(out.data() + s.offset, data.data() + s.file, s.size);
    for (auto &f : fixups) {
      u64 value = base + f.value;
      memcpy(out.data() + f.at, &value, sizeof value);
    }
    return out;
  }

  // The driver ignores the local or global binding of a defined symbol, but
  // resolves only undefined global ones.
  Bytes unbound() const {
    Bytes out = data;
    for (u64 at : moved) {
      auto s = load<Elf64_Sym>(out, at);
      s.st_info = ELF64_ST_INFO(STB_GLOBAL, STT_OBJECT);
      s.st_shndx = SHN_UNDEF;
      s.st_value = 0;
      memcpy(out.data() + at, &s, sizeof s);
    }
    return out;
  }

private:
  // Kernels take the address of a constant relative to a bank address that
  // the driver stores in c[0x0][0x120]. Err on the side of a match. Older and
  // newer generations are assumed to do so.
  void scanConstants(const std::vector<Elf64_Shdr> &all, const std::vector<std::string> &names) {
    if (std::none_of(symbols.begin(), symbols.end(), [](auto &s) { return s.second.constant; }))
      return;
    u32 flags = load<Elf64_Ehdr>(data, 0).e_flags;
    if ((flags >> 8 & 0xff) / 10 != 12) {
      constantPointers = true;
      return;
    }
    for (u32 i = 0; i < all.size() && !constantPointers; ++i) {
      if (!names[i].starts_with(".text") || all[i].sh_type != SHT_PROGBITS)
        continue;
      auto code = part(data, all[i].sh_offset, all[i].sh_size);
      for (u64 at = 0; at + 16 <= code.size() && !constantPointers; at += 16) {
        u64 word = load<u64>(code, at);
        bool uniform = (word & 0xfff) == 0x7ac; // LDCU packs the offset one bit lower
        constantPointers = (word >> (uniform ? 37 : 38) & 0xffff) == 0x120;
      }
    }
  }
};
} // namespace vx
