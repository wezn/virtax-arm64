"""Run from worker/gpu after building .build/{virtax-gpu-owner,lib/libcuda.so.1}."""
import ctypes
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from server import HEADER, MAGIC, OPEN, CLOSE, REPLY, SYNC, exactly


def client(mode):
    call = ctypes.CDLL(".build/lib/libcuda.so.1").vxGpuCall
    assert call(SYNC, None, 0, None, None) == 0
    if mode == "kill":
        os.kill(os.getpid(), signal.SIGKILL)
    if mode == "exec":
        os.execl("/bin/cat", "cat")
    if mode == "fork":
        child = os.fork()
        if not child:
            assert call(SYNC, None, 0, None, None) == 0
            os._exit(0)
        assert os.waitpid(child, 0)[1] == 0
        assert sys.stdin.buffer.read(1) == b"x"
        assert call(SYNC, None, 0, None, None) == 0
    os._exit(0)


def exercise(listener, mode):
    def frame(op, seq, expected=None, drop=False):
        with listener.accept()[0] as conn:
            conn.settimeout(5)
            magic, operation, sid, number, size, reserved = HEADER.unpack(exactly(conn, HEADER.size))
            assert (magic, operation, number, size, reserved) == (MAGIC, op, seq, 0, 0)
            assert sid and (expected is None or sid == expected)
            if mode == "opening" and op == OPEN:
                p.kill()
                assert p.wait(timeout=5) == -signal.SIGKILL
            if not drop:
                conn.sendall(REPLY.pack(MAGIC, 0, seq, 0, 0))
            return sid

    with subprocess.Popen([sys.executable, __file__, mode], stdin=subprocess.PIPE) as p:
        try:
            sid = frame(OPEN, 1)
            if mode == "opening":
                frame(CLOSE, 0, sid)
                return
            frame(SYNC, 2, sid, drop=True)
            frame(SYNC, 2, sid)
            if mode == "fork":
                child = frame(OPEN, 1)
                frame(SYNC, 2, child)
                assert child != sid
                frame(CLOSE, 0, child)
                p.stdin.write(b"x")
                p.stdin.flush()
                frame(SYNC, 3, sid)
            frame(CLOSE, 0, sid, drop=True)
            frame(CLOSE, 0, sid)
            if mode == "exec":
                assert p.poll() is None
                p.stdin.close()
            assert p.wait(timeout=5) == (-signal.SIGKILL if mode == "kill" else 0)
        finally:
            if p.poll() is None:
                p.kill()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        client(sys.argv[1])
    with tempfile.TemporaryDirectory() as root, socket.socket(socket.AF_UNIX) as listener:
        path = os.environ["VIRTAX_GPU_SOCKET"] = root + "/gpu"
        listener.bind(path)
        listener.listen()
        listener.settimeout(6)
        with subprocess.Popen([".build/virtax-gpu-owner"]) as monitor:
            try:
                deadline = time.monotonic() + 5
                while "@virtax.gpu.owner.v1" + path not in Path("/proc/net/unix").read_text():
                    assert monitor.poll() is None and time.monotonic() < deadline
                    time.sleep(.01)
                exercise(listener, "opening")
                for mode in ["kill", "exit", "exec", "fork"] * 10:
                    exercise(listener, mode)
            finally:
                monitor.terminate()
