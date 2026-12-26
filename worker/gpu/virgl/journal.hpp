#pragma once
// What it takes to rebuild the renderer's state: every command that changed it
// and the guest memory those commands read.
//
// Contexts and resources that were ever attached to each other form a group.
// Once a group has no live members, nothing depends on its commands any more.
#include "layout.hpp"
#include <algorithm>
#include <map>
#include <memory>
#include <set>
#include <utility>

namespace vx::virgl {
constexpr u64 JournalLimit = 512ULL * MiB;

// Rows of a resource's backing pages.
struct Capture {
  u32 resource;
  u64 offset;
  Layout layout;
  Bytes data; // The rows without gaps.
  template <class F> void each(F f) const {
    for (u64 z = 0; z < layout.layers; ++z)
      for (u64 y = 0; y < layout.rows; ++y)
        f(offset + z * layout.layerStride + y * layout.stride, layout.row);
  }
};

struct Record {
  u32 code; // The response.
  Bytes request;
  std::vector<Capture> captures;
  u64 size() const {
    u64 n = 256 + request.size(); // Including the allocator's share.
    for (const auto &c : captures)
      n += sizeof(c) + c.data.size();
    return n;
  }
};

class Journal {
public:
  struct Group {
    std::map<u64, Record> records;
    u64 bytes = 0, members = 1;
    std::string lost; // Why there are no records.
    std::shared_ptr<Group> parent;
  };
  using Handle = std::shared_ptr<Group>;

  // A new group for one context or resource.
  Handle open() {
    auto group = std::make_shared<Group>();
    groups_.insert(group.get());
    return group;
  }
  // The context or resource is gone.
  void close(Handle handle) {
    auto &group = root(handle);
    if (--group.members == 0) {
      forget(group);
      groups_.erase(&group);
    }
  }
  void join(Handle &a, Handle &b) {
    if (&root(a) == &root(b))
      return;
    Handle to = a, from = b;
    if (to->records.size() < from->records.size())
      std::swap(to, from);
    to->members += from->members;
    if (to->lost.empty())
      to->lost = from->lost;
    to->bytes += std::exchange(from->bytes, 0);
    to->records.merge(from->records);
    if (!to->lost.empty())
      forget(*to);
    groups_.erase(from.get());
    from->parent = to;
  }
  void add(Handle &handle, Record record) {
    auto &group = root(handle);
    if (!group.lost.empty())
      return;
    auto size = record.size();
    group.bytes += size;
    bytes_ += size;
    ++records_;
    group.records.emplace(next_++, std::move(record));
    while (bytes_ > JournalLimit) {
      auto largest = std::max_element(groups_.begin(), groups_.end(),
                                      [](auto a, auto b) { return a->bytes < b->bytes; });
      lose(**largest, "too much rendering since a live context or resource was created");
    }
  }
  bool lost(Handle &handle) { return !root(handle).lost.empty(); }
  void lose(Handle &handle, const std::string &why) { lose(root(handle), why); }
  void clear() {
    groups_.clear();
    bytes_ = records_ = 0;
  }

  // Empty if a checkpoint is possible.
  std::string blocked() const {
    for (auto group : groups_)
      if (!group->lost.empty())
        return group->lost;
    return {};
  }
  std::vector<const Record *> inOrder() const {
    std::map<u64, const Record *> all;
    for (auto group : groups_)
      for (const auto &[order, record] : group->records)
        all.emplace(order, &record);
    std::vector<const Record *> list;
    for (auto [order, record] : all)
      list.push_back(record);
    return list;
  }
  u64 bytes() const { return bytes_; }
  u64 records() const { return records_; }

private:
  static Group &root(Handle &handle) {
    while (handle->parent)
      handle = Handle(handle->parent);
    return *handle;
  }
  void forget(Group &group) {
    bytes_ -= std::exchange(group.bytes, 0);
    records_ -= group.records.size();
    group.records.clear();
  }
  void lose(Group &group, const std::string &why) {
    forget(group);
    group.lost = why;
  }

  std::set<Group *> groups_; // Without parents.
  u64 bytes_ = 0, records_ = 0, next_ = 0;
};
} // namespace vx::virgl
