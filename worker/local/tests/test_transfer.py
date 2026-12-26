"""Check publication of monitor frames and point archives on HTTP disconnect."""

import http.client
import io
from unittest.mock import Mock

import test_virgl as local


class Download(local.Temporary):
    def response(self, data):
        sock = Mock()
        sock.makefile.return_value = io.BytesIO(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n" + data)
        response = http.client.HTTPResponse(sock)
        response.begin()
        self.addCleanup(response.close)
        return response

    def test_incomplete_response_leaves_no_file(self):
        download = local.load("point_transfer.py").download
        path = self.home / "frame.png"
        with self.assertRaises(http.client.IncompleteRead):
            download(self.response(b"abc"), path)
        self.assertEqual(list(self.home.iterdir()), [])
        download(self.response(b"abcde"), path)
        self.assertEqual(path.read_bytes(), b"abcde")
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        with self.assertRaisesRegex(SystemExit, "already exists"):
            download(self.response(b"12345"), path)
        self.assertEqual(path.read_bytes(), b"abcde")
