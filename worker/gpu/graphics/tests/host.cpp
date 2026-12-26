// Exercise the nested protocol and checkpoint boundary without a VM.
#include "../commands.hpp"
#include "../host.hpp"
#include "../../host/checkpoint.hpp"
#include <cstdio>
#include <future>

using namespace vx;
using namespace vx::graphics;

namespace {
Packet request(Cmd cmd, std::initializer_list<u32> args = {}) {
  Packet p;
  p.u(Protocol).u(u32(cmd));
  for (auto word : args)
    p.u(word);
  return p;
}

u32 issue(Context &context, const Packet &packet, GLenum expected = GL_NO_ERROR) {
  Reader in(packet.data);
  Packet out;
  context.dispatch(in, out);
  in.end();
  Reader result(out.data);
  valid(result.u() == expected, "unexpected GL error");
  auto value = result.data.empty() ? 0 : result.u();
  result.end();
  return value;
}

template <typename F> void rejected(F fn) {
  try {
    fn();
  } catch (const std::exception &) {
    return;
  }
  throw std::runtime_error("bad request/checkpoint accepted");
}

void save(Context &ctx, const char *path) {
  Out file(path);
  ctx.save(file);
  file.finish();
}
void load(Context &ctx, const char *path) {
  In file(path);
  ctx.restore(file);
  file.end();
}
void color(Context &ctx, float r, float g, float b) {
  auto p = request(Cmd::ClearColor);
  p.f(r).f(g).f(b).f(1);
  issue(ctx, p);
  issue(ctx, request(Cmd::Clear, {GL_COLOR_BUFFER_BIT}));
}
u32 pixel(Context &ctx) {
  return issue(ctx, request(Cmd::ReadPixels, {0, 0, 1, 1, GL_RGBA, GL_UNSIGNED_BYTE}));
}
} // namespace

int main(int argc, char **argv) {
  valid(argc == 2);
  auto path = argv[1];
  Context source, left, right;
  issue(source, request(Cmd::Probe));
  save(source, path);
  load(right, path);
  auto start = request(Cmd::Start, {40, 23});
  rejected([&] { issue(source, request(Cmd::Start, {MaxDimension + 1, 1})); });
  issue(source, start);
  rejected([&] { issue(source, start); });
  rejected([&] { issue(source, request(Cmd::Clear, {GL_COLOR_BUFFER_BIT, 0})); });
  rejected([&] { issue(source, request(Cmd::End)); });
  color(source, 1, 0, 0);
  valid(std::async(std::launch::async, [&] { return pixel(source); }).get() == 0xff0000ff);
  u32 buffer = issue(source, request(Cmd::Generate, {u32(Kind::Buffer), 1}));
  valid(buffer != 0);
  issue(source, request(Cmd::Bind, {u32(Kind::Buffer), GL_ARRAY_BUFFER, buffer}));
  issue(source, request(Cmd::BufferData, {GL_ARRAY_BUFFER, 12, GL_STATIC_DRAW, 1, 2, 3}));
  issue(source, request(Cmd::BufferData, {GL_ARRAY_BUFFER, MaxBuffers + 1, GL_STATIC_DRAW}),
        GL_OUT_OF_MEMORY);
  valid(issue(source, request(Cmd::Error)) == GL_OUT_OF_MEMORY);
  issue(source, request(Cmd::BufferSubData, {GL_ARRAY_BUFFER, 4, 10, 0}), GL_INVALID_VALUE);
  issue(source, request(Cmd::Bind, {u32(Kind::Texture), GL_TEXTURE_2D, buffer}),
        GL_INVALID_OPERATION);
  valid(issue(source, request(Cmd::Error)) == GL_INVALID_VALUE);
  issue(source, request(Cmd::Enable, {0xffffffff}), GL_INVALID_ENUM);
  save(source, path);
  std::async(std::launch::async, [&] { load(left, path); }).get();
  load(right, path);
  color(source, 0, 1, 0);
  color(left, 0, 0, 1);
  valid(pixel(source) == 0xff00ff00 && pixel(left) == 0xffff0000 && pixel(right) == 0xff0000ff);
  for (auto *ctx : {&source, &left, &right}) {
    valid(issue(*ctx, request(Cmd::Error)) == GL_INVALID_ENUM);
    valid(issue(*ctx, request(Cmd::Error)) == GL_NO_ERROR);
    valid(issue(*ctx, request(Cmd::GetState, {GL_ARRAY_BUFFER_BINDING, GL_INT})) == buffer);
    valid(issue(*ctx, request(Cmd::GetBuffer, {GL_ARRAY_BUFFER, GL_BUFFER_SIZE})) == 12);
  }

  // Change individual fields and recompute the outer checksum. Restore must
  // reject semantic mismatches before replacing a live context.
  In input(path);
  Bytes data(input.left);
  input.raw(data.data(), data.size());
  auto corrupt = [&](View field) {
    valid(!field.empty());
    Bytes bad = data;
    bad[field.data() - data.data()] ^= 0x80;
    Out output(path);
    output.raw(bad.data(), bad.size());
    output.finish();
    rejected([&] { load(left, path); });
    valid(pixel(left) == 0xffff0000);
  };
  Reader fields(data);
  corrupt(fields.take(sizeof(u64))); // ABI
  valid(fields.get() == 1);
  corrupt(fields.take(fields.get())); // NVIDIA renderer/version
  fields.get();                       // width
  fields.get();                       // height
  corrupt(fields.take(sizeof(u64)));  // pending GL error
  auto count = fields.get();
  bool changedName = false;
  for (u64 i = 0; i < count; ++i) {
    Reader entry(fields.take(fields.get()));
    valid(entry.u() == Protocol);
    auto command = entry.take(sizeof(u32));
    auto reply = fields.take(fields.get());
    if (Cmd(Reader(command).u()) == Cmd::Generate) {
      corrupt(command); // unknown opcode
      corrupt(reply);   // different virtual name
      changedName = true;
    }
  }
  valid(changedName);
  corrupt(fields.take(32)); // default framebuffer digest
  fields.end();
  issue(left, request(Cmd::Stop));
  issue(right, request(Cmd::Stop));

  // Exhaust the journal without exhausting video memory.
  Packet large = request(Cmd::BufferData, {GL_ARRAY_BUFFER, Transfer, GL_DYNAMIC_DRAW});
  large.data.resize(large.data.size() + Transfer);
  for (u32 i = 0; i < MaxReplay / Transfer; ++i)
    issue(source, large);
  rejected([&] { save(source, path); });
  color(source, 1, 1, 0);
  valid(pixel(source) == 0xff00ffff);
  issue(source, request(Cmd::Stop));
  issue(source, start);
  save(source, path);
  load(right, path);
  valid(pixel(right) == 0);

  // Small state changes hit the command-count limit before the byte limit.
  auto small = request(Cmd::ClearColor, {0, 0, 0, 0});
  for (u32 i = 0; i <= MaxCommands; ++i)
    issue(right, small);
  rejected([&] { save(right, path); });
  color(right, 1, 0, 1);
  valid(pixel(right) == 0xffff00ff);
  std::remove(path);
  std::puts("PASS host thread migration, checkpoints, independent forks, bounds, errors");
}
