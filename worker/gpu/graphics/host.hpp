#pragma once
#include "../wire.hpp"
#include <memory>

namespace vx {
struct Out;
struct In;
namespace graphics {
// One serialized guest session. There is no affinity to a backend thread.
class Context {
public:
  Context();
  ~Context();
  void dispatch(Reader &in, Packet &out);
  void save(Out &out);
  void restore(In &in);

private:
  struct State;
  std::unique_ptr<State> state;
};
} // namespace graphics
} // namespace vx
