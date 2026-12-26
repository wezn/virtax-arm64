#include "../commands.hpp"
#include "../host.hpp"
#include "../../host/checkpoint.hpp"
#include <cstdio>
#include <cstdlib>
#include <sys/wait.h>

using namespace vx;
using namespace vx::graphics;

int main(int argc, char **argv) {
  valid(argc >= 4, "usage: run BUILD {direct|replay|draw|compile|link} executable [args...]");
  std::string build = argv[1], mode = argv[2];
  bool replay = mode == "replay";
  bool afterDraw = mode == "draw";
  bool afterCompile = mode == "compile", afterLink = mode == "link";
  valid(replay || afterDraw || afterCompile || afterLink || mode == "direct");
  u64 presents = 0, interval = 1;
  if (auto every = std::getenv("VX_TEST_REPLAY_EVERY")) {
    interval = std::strtoull(every, nullptr, 10);
    valid(interval > 0);
  }
  int sockets[2];
  valid(!socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), "socketpair");
  pid_t child = fork();
  valid(child >= 0, "fork");
  if (!child) {
    close(sockets[0]);
    auto path = build + "/guest:" + build + "/test";
    if (auto previous = std::getenv("LD_LIBRARY_PATH"))
      path += std::string(":") + previous;
    setenv("LD_LIBRARY_PATH", path.c_str(), 1);
    setenv("VX_TEST_FD", std::to_string(sockets[1]).c_str(), 1);
    execvp(argv[3], argv + 3);
    std::perror("execvp");
    _exit(127);
  }

  close(sockets[1]);
  auto point = build + "/test/replay." + std::to_string(child);
  u64 sequence = 0;
  int restores = 0;
  bool failed = false;
  try {
    auto context = std::make_unique<Context>();
    Header request;
    while (receiveAll(sockets[0], &request, sizeof(request))) {
      valid(request.magic == Magic && request.op == Op::Gl && request.session == 1 &&
            request.sequence == ++sequence && !request.reserved && request.size <= MaxRequest);
      Bytes data(request.size);
      valid(receiveAll(sockets[0], data.data(), data.size()));
      Reader in(data);
      Packet out;
      context->dispatch(in, out);
      in.end();

      Reader command(data);
      command.u();
      auto cmd = Cmd(command.u());
      bool boundary = (afterDraw && (cmd == Cmd::DrawArrays || cmd == Cmd::DrawElements)) ||
                      (afterCompile && cmd == Cmd::CompileShader) ||
                      (afterLink && cmd == Cmd::LinkProgram);
      if ((replay && cmd == Cmd::Present && ++presents % interval == 0) ||
          (!restores && boundary)) {
        {
          Out file(point.c_str());
          context->save(file);
          file.finish();
        }
        context.reset();
        context = std::make_unique<Context>();
        In file(point.c_str());
        context->restore(file);
        file.end();
        ++restores;
      }
      Reply reply{Magic, 0, sequence, u32(out.data.size()), 0};
      valid(sendAll(sockets[0], &reply, sizeof(reply)) &&
            sendAll(sockets[0], out.data.data(), out.data.size()));
    }
  } catch (const std::exception &e) {
    std::fprintf(stderr, "graphics backend failed at call %lu: %s\n", sequence, e.what());
    failed = true;
  }
  close(sockets[0]);
  std::remove(point.c_str());
  int status;
  while (waitpid(child, &status, 0) < 0)
    valid(errno == EINTR);
  std::fprintf(stderr, "forwarded %lu graphics calls, restored %d times, child status %d\n",
               sequence, restores, status);
  if (failed || !sequence || (mode != "direct" && !restores) || !WIFEXITED(status))
    return 2;
  return WEXITSTATUS(status);
}
