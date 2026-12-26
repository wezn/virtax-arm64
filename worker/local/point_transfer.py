"""Stream complete ARM64 points between private local workers."""

import argparse
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from urllib.parse import urlsplit


def name(raw):
    if not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,30}[a-z0-9])?", raw):
        raise argparse.ArgumentTypeError("invalid local resource name")
    return raw


def copy_response(stream, output):
    shutil.copyfileobj(stream, output, 1024 * 1024)
    # HTTPResponse.read(size) can return EOF before Content-Length is met.
    # Chunked responses signal premature EOF themselves.
    if stream.length:
        raise http.client.IncompleteRead(b"", stream.length)


def download(stream, path):
    if path == "-":
        if sys.stdout.isatty():
            raise SystemExit("Choose an output file or pipe the output to another program")
        copy_response(stream, sys.stdout.buffer)
        sys.stdout.buffer.flush()
        return
    dest = Path(path)
    if os.path.lexists(dest):
        raise SystemExit(f"{dest} already exists")
    # Publish a complete, private file without overwriting a concurrent export.
    with tempfile.NamedTemporaryFile(dir=dest.parent, prefix=".point-") as target:
        copy_response(stream, target)
        target.flush()
        os.fsync(target.fileno())
        os.link(target.name, dest)


def transfer(conn, options, headers):
    path = "/api/v1/points/" + options.point
    exporting = options.command == "export"
    if exporting:
        conn.request("GET", path + "/archive", headers=headers)
    else:
        headers["Content-Type"] = "application/octet-stream"
        path += "/import/" + options.network
        try:
            if options.input == "-":
                if sys.stdin.isatty():
                    raise SystemExit("Choose an input file or pipe an archive into this command")
                conn.request("POST", path, sys.stdin.buffer, headers=headers)
            else:
                with open(options.input, "rb") as source:
                    conn.request("POST", path, source, headers=headers)
        except BrokenPipeError:
            # A duplicate name or incompatible machine can be rejected before
            # the worker needs the rest of a large upload. Read its error.
            pass
    with conn.getresponse() as response:
        if response.status != 200:
            try:
                error = json.loads(response.read(16384))["error"]
            except (ValueError, KeyError, TypeError):
                error = f"Worker returned HTTP {response.status}"
            raise SystemExit(error)
        if exporting:
            if response.getheader("Content-Type") != "application/octet-stream":
                raise SystemExit("Worker did not return a point archive")
            download(response, options.output)
        else:
            print(json.load(response)["name"])


def main(args, home):
    parser = argparse.ArgumentParser(prog=f"{Path(sys.argv[0]).name} point")
    verbs = parser.add_subparsers(dest="command", required=True)
    export = verbs.add_parser("export", description="Save a private archive containing guest RAM and disks.")
    export.add_argument("point", type=name)
    export.add_argument("--output", required=True, help="new archive path or - for stdout")
    restore = verbs.add_parser("import", description="Import a point from a trusted source only. This does not start a VM.")
    restore.add_argument("point", type=name, help="new local point name")
    restore.add_argument("--input", required=True, help="archive path or - for stdin")
    restore.add_argument("--network", type=name, required=True, help="compatible local network")
    options = parser.parse_args(args)
    url = urlsplit((home / "url").read_text().strip())
    if url.scheme != "http" or url.hostname != "127.0.0.1" or not url.port:
        raise SystemExit("Use a local ARM64 worker")
    auth = "Bearer " + (home / "token").read_text().strip()
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=180, blocksize=256 * 1024)
    try:
        transfer(conn, options, {"Authorization": auth})
    except http.client.HTTPException as error:
        raise SystemExit(f"Point transfer failed ({error})") from None
    finally:
        conn.close()
