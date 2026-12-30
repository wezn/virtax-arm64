"""Flows for worker/try/move-flows, the same file in every place it runs (a machine, the host that runs the
judge, the outside echo host).

  serve PORT             echo every line back, to any number of connections
  keep HOST PORT LOG     one connection: a line every 50 ms, each answer timed; a broken connection is written
                         down and made again
  ask HOST PORT LOG      a new connection every 50 ms: one line, its answer timed, closed
  both PORT HOST PORT LOG   serve PORT, and keep a connection to HOST PORT
  judge LOG FROM TO      from a LOG and a window of epoch seconds: the longest time without an answer in it,
                         and how many times the connection broke in it, as JSON

For worker/try/fork-flows, a machine that speaks first and a caller that only listens:
  talk PORT LOG          to each connection, a line every 50 ms, the caller's echo of each timed
  stream PORT            to each connection, a line every 50 ms, never reading
  echo HOST PORT LOG     the caller of talk: echo each line back, each written down as it comes
  listen HOST PORT LOG   the caller of stream: never write, each line written down as it comes
  fork DIR OUTHOST OUTPORT PEERHOST PEERPORT
                         talk on 7001 (DIR/talk.log), stream on 7002, and a kept connection to OUTHOST OUTPORT
                         (DIR/outbound.log) and to PEERHOST PEERPORT (DIR/east-west.log); and on 127.0.0.1:7009 a
                         token it drew at its start and keeps in memory alone (never on its disk): a machine started
                         from a point of it answers the same token, one started anew another
  marker                 the token 127.0.0.1:7009 answers, on one line

A LOG has one line per event: "ok SENT ANSWERED", "broke WHEN why", "fail WHEN why".
"""

import json
import os
import socket
import sys
import threading
import time

EVERY = 0.05


def serve(port):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("0.0.0.0", port))
    listener.listen(64)

    def echo(connection):
        with connection:
            reader = connection.makefile("rb")
            for line in reader:
                connection.sendall(line)

    while True:
        connection, _ = listener.accept()
        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        threading.Thread(target=echo, args=(connection,), daemon=True).start()


def connect(host, port):
    connection = socket.create_connection((host, port), timeout=3)
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    return connection


def keep(host, port, log):
    os.makedirs(os.path.dirname(log) or ".", exist_ok=True)
    out = open(log, "a", buffering=1)
    sequence = 0
    while True:
        try:
            connection = connect(host, port)
            connection.settimeout(30)
            reader = connection.makefile("rb")
        except OSError as error:
            out.write("fail %.3f %s\n" % (time.time(), str(error).replace(" ", "_")))
            time.sleep(EVERY)
            continue
        try:
            while True:
                sent = time.time()
                sequence += 1
                connection.sendall(b"%d\n" % sequence)
                answer = reader.readline()
                if not answer:
                    raise OSError("closed by the other side")
                out.write("ok %.3f %.3f\n" % (sent, time.time()))
                time.sleep(max(0, EVERY - (time.time() - sent)))
        except OSError as error:
            out.write("broke %.3f %s\n" % (time.time(), str(error).replace(" ", "_")))
            connection.close()


def ask(host, port, log):
    out = open(log, "a", buffering=1)
    while True:
        sent = time.time()
        try:
            with connect(host, port) as connection:
                connection.sendall(b"1\n")
                if not connection.makefile("rb").readline():
                    raise OSError("closed by the other side")
            out.write("ok %.3f %.3f\n" % (sent, time.time()))
        except OSError as error:
            out.write("fail %.3f %s\n" % (time.time(), str(error).replace(" ", "_")))
        time.sleep(max(0, EVERY - (time.time() - sent)))


def talk(port, log):
    os.makedirs(os.path.dirname(log) or ".", exist_ok=True)
    out = open(log, "a", buffering=1)

    def speak(connection):
        with connection:
            reader = connection.makefile("rb")
            sequence = 0
            try:
                while True:
                    sent = time.time()
                    sequence += 1
                    connection.sendall(b"%d\n" % sequence)
                    if not reader.readline():
                        raise OSError("closed by the other side")
                    out.write("ok %.3f %.3f\n" % (sent, time.time()))
                    time.sleep(max(0, EVERY - (time.time() - sent)))
            except OSError as error:
                out.write("broke %.3f %s\n" % (time.time(), str(error).replace(" ", "_")))

    accept(port, speak)


def stream(port):
    def send(connection):
        with connection:
            try:
                while True:
                    connection.sendall(b"%.3f\n" % time.time())
                    time.sleep(EVERY)
            except OSError:
                pass

    accept(port, send)


def accept(port, each, address="0.0.0.0"):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind((address, port))
    listener.listen(64)
    while True:
        connection, _ = listener.accept()
        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        threading.Thread(target=each, args=(connection,), daemon=True).start()


def follow(host, port, log, answer):
    """A caller that reads what the other side sends first, writing each line down as it comes, and echoes it
    back when ANSWER; a broken connection is written down and made again."""
    out = open(log, "a", buffering=1)
    while True:
        try:
            connection = connect(host, port)
            connection.settimeout(30)
            reader = connection.makefile("rb")
        except OSError as error:
            out.write("fail %.3f %s\n" % (time.time(), str(error).replace(" ", "_")))
            time.sleep(EVERY)
            continue
        try:
            while True:
                line = reader.readline()
                if not line:
                    raise OSError("closed by the other side")
                if answer:
                    connection.sendall(line)
                now = time.time()
                out.write("ok %.3f %.3f\n" % (now, now))
        except OSError as error:
            out.write("broke %.3f %s\n" % (time.time(), str(error).replace(" ", "_")))
            connection.close()


def judge(log, start, end):
    last, longest, broke, failed, answers = None, 0.0, 0, 0, 0
    for line in open(log):
        words = line.split()
        if len(words) < 2:
            continue
        when = float(words[2] if words[0] == "ok" and len(words) > 2 else words[1])
        if when < start - 5:
            continue
        if when > end + 2:
            break
        if words[0] == "ok":
            if last is not None and when >= start:
                longest = max(longest, when - last)
            last = when
            answers += 1 if when >= start else 0
        elif when >= start:
            broke += words[0] == "broke"
            failed += words[0] == "fail"
    print(json.dumps({"longest_ms": int(longest * 1000), "broke": broke, "failed": failed, "answers": answers}))


if __name__ == "__main__":
    what = sys.argv[1]
    if what == "serve":
        serve(int(sys.argv[2]))
    elif what == "keep":
        keep(sys.argv[2], int(sys.argv[3]), sys.argv[4])
    elif what == "ask":
        ask(sys.argv[2], int(sys.argv[3]), sys.argv[4])
    elif what == "both":
        threading.Thread(target=serve, args=(int(sys.argv[2]),), daemon=True).start()
        keep(sys.argv[3], int(sys.argv[4]), sys.argv[5])
    elif what == "talk":
        talk(int(sys.argv[2]), sys.argv[3])
    elif what == "stream":
        stream(int(sys.argv[2]))
    elif what == "echo":
        follow(sys.argv[2], int(sys.argv[3]), sys.argv[4], True)
    elif what == "listen":
        follow(sys.argv[2], int(sys.argv[3]), sys.argv[4], False)
    elif what == "marker":
        with socket.create_connection(("127.0.0.1", 7009), timeout=5) as connection:
            print(connection.makefile("r").readline().strip())
    elif what == "fork":
        folder = sys.argv[2]
        token = os.urandom(16).hex().encode() + b"\n"

        def answer(connection):
            with connection:
                connection.sendall(token)

        threading.Thread(target=lambda: accept(7009, answer, "127.0.0.1"), daemon=True).start()
        threading.Thread(target=talk, args=(7001, folder + "/talk.log"), daemon=True).start()
        threading.Thread(target=stream, args=(7002,), daemon=True).start()
        threading.Thread(target=keep, args=(sys.argv[3], int(sys.argv[4]), folder + "/outbound.log"),
                         daemon=True).start()
        keep(sys.argv[5], int(sys.argv[6]), folder + "/east-west.log")
    elif what == "judge":
        judge(sys.argv[2], float(sys.argv[3]), float(sys.argv[4]))
