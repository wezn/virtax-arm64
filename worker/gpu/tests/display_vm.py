#!/usr/bin/env python3
"""Fork a paused virtual monitor and compare three futures with uninterrupted GPU runs."""

import hashlib
import io
import json
import sys
import time
import urllib.error
import urllib.request

from PIL import Image

sys.dont_write_bytecode = True
import display_stage  # noqa: E402
import mesa_vm as vm  # noqa: E402
from mesa_vm import equal, require  # noqa: E402

GUEST = display_stage.GUEST
STATE = GUEST + "/state"
FIELDS = ("steps", "rng", "fate", "water", "sparks", "trails", "picture")
FATES = ("bloom", "storm", "collapse")


def pixels(worker, name, state):
    ppm = worker.read(name, state + "/picture.ppm")
    header = b"P6\n1280 720\n255\n"
    require(ppm.startswith(header) and len(ppm) == len(header) + 1280 * 720 * 3, "invalid guest picture")
    return ppm[len(header) :]


class Display(vm.Branch):
    state = STATE
    commands = ("step", "fate")


class Scenario(vm.Scenario):
    guest = GUEST
    launch = vm.launch(GUEST, "display")

    def frame(self, name, expected, label):
        url = self.worker.url + f"machines/{name}/display"
        if label == "source":
            try:
                with self.worker.http.open(url, timeout=10):
                    raise vm.Failure("monitor accepted anonymous access")
            except urllib.error.HTTPError as error:
                equal(error.code, 401, "anonymous display request")
                self.passed("anonymous display requests return HTTP 401")
        request = urllib.request.Request(url, headers={"Authorization": "Bearer " + self.worker.token})
        deadline = time.monotonic() + 5
        while True:
            with self.worker.http.open(request, timeout=10) as answer:
                equal(answer.headers.get_content_type(), "image/png", "monitor content type")
                data = answer.read()
            with Image.open(io.BytesIO(data)) as image:
                equal((image.format, image.size, image.mode), ("PNG", (1280, 720), "RGB"), label)
                if image.tobytes() == expected:
                    break
            require(time.monotonic() < deadline, f"{label}: host pixels differ from guest")
            time.sleep(0.1)
        if self.options.pictures:
            self.options.pictures.mkdir(parents=True, exist_ok=True)
            (self.options.pictures / f"{label}.png").write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    def verify(self, branch, label):
        reply = branch.ask("check")
        equal(reply["running"], False, label)
        rgb = pixels(self.worker, branch.name, STATE)
        digest = self.frame(branch.name, rgb, label)
        key = tuple(branch.history)
        if key not in self.known:
            state = GUEST + "/replay"
            text = self.worker.script(
                "control", vm.REPLAY, "replay", GUEST + "/display", state, "--replay", state, *key, timeout=120
            )
            self.known[key] = json.loads(text), pixels(self.worker, "control", state)
        control, reference = self.known[key]
        for record in (reply, control):
            for field in ("wrong_pixels", "broken"):
                equal(record[field], 0, f"{label} {field}")
        if rgb != reference:
            wrong = sum(rgb[i : i + 3] != reference[i : i + 3] for i in range(0, len(rgb), 3))
            raise vm.Failure(f"{label}: {wrong} pixels differ from uninterrupted replay")
        for field in FIELDS:
            equal(reply[field], control[field], f"{label} {field}")
        identity = reply["pid"], reply["nonce"]
        if label == "source":
            self.identity = identity
        equal(identity, self.identity, f"{label} process")
        evidence = {k: reply[k] for k in (*FIELDS, "pid", "nonce", "wrong_pixels", "broken")}
        print(json.dumps({"frame": label, **evidence, "png_sha256": digest}), flush=True)
        return reply

    def run(self):
        self.worker.api("networks", {"name": "graphics", "vgpu": True, "virgl": True, "display": True})
        self.flags = ["--paused"]
        self.create("source")
        self.create("control")
        source = Display(self.worker, "source")
        self.worker.script("source", f"touch {GUEST}/start", "start")
        identity = json.loads(self.worker.script("source", vm.READY, "ready", STATE))
        require(identity["mode"].startswith("1280x720@"), "wrong monitor mode")
        self.passed(f"{identity['mode']} on {identity['card']} with {identity['samples']} MSAA samples")
        # Frame 373 of the storm exposed variation in the light trails on GB10.
        # The server draws one frame at startup and identify draws ten more.
        source.history = ["step 1"]
        source.ask("step 62")
        self.identify(source, identity)
        base = self.verify(source, "source")
        equal(base["steps"], 73, "seed frame")
        self.capture(source, "seed")
        require(self.worker.record("points", "seed")["display"], "point lacks virtual monitor")
        branches = []
        for fate in FATES:
            branch = self.clone("seed", fate, source)
            self.verify(branch, fate + "-paused")
            branches.append(branch)
        pictures = {base["picture"]}
        for branch in branches:
            branch.ask("fate " + branch.name)
            branch.ask("step 300")
            end = self.verify(branch, branch.name)
            equal(end["fate"], branch.name, "fate")
            equal(end["steps"], base["steps"] + 300, "frame")
            pictures.add(end["picture"])
        equal(len(pictures), 4, "distinct pictures")
        self.verify(source, "source-after")
        for branch, label in ((source, "resumed"), (branches[0], "bloom-resumed")):
            start = branch.ask("run")["steps"]
            time.sleep(1)
            count = branch.ask("pause")["steps"] - start
            require(count > 0, f"{branch.name} did not resume")
            branch.history.append(f"step {count}")
            self.verify(branch, label)
        self.passed("all host PNGs, guest framebuffers and GPU state against uninterrupted replays")


if __name__ == "__main__":
    sys.exit(vm.main(Scenario, display_stage, __doc__))
