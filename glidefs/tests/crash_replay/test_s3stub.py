"""The stub's conditional DELETE and create-only multipart completion, as S3 answers them (the daemon's startup store probe
refuses a store without them). Run: python3 -m unittest test_s3stub (no root, no devices)."""
import json
import os
import tempfile
import unittest
import urllib.error
import urllib.request

import s3stub


def call(port, method, path, body=None, headers=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/crash/{path}", data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


class Stub(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.st = s3stub.State(journal_dir=self.tmp.name)
        self.srv = s3stub.serve(self.st, 0)
        self.port = self.srv.server_address[1]

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        self.tmp.cleanup()

    def journal(self):
        return [json.loads(l) for l in open(os.path.join(self.tmp.name, "ops.jsonl"))]

    def test_a_stale_etag_delete_is_refused_and_the_object_stays(self):
        _, h, _ = call(self.port, "PUT", "k", b"one")
        etag = h["ETag"]
        code, _, _ = call(self.port, "DELETE", "k", headers={"If-Match": '"stale"'})
        self.assertEqual(code, 412)
        self.assertEqual(call(self.port, "GET", "k")[2], b"one")
        self.assertEqual([r["op"] for r in self.journal()], ["put"], "a refused delete leaves no journal entry")
        self.assertEqual(call(self.port, "DELETE", "k", headers={"If-Match": etag})[0], 204)
        self.assertEqual(call(self.port, "GET", "k")[0], 404)
        self.assertEqual([r["op"] for r in self.journal()], ["put", "del"])

    def test_an_if_match_delete_of_an_absent_key_is_404(self):
        self.assertEqual(call(self.port, "DELETE", "gone", headers={"If-Match": '"x"'})[0], 404)
        self.assertEqual(self.journal() if os.path.getsize(os.path.join(self.tmp.name, "ops.jsonl")) else [], [])

    def test_an_unconditional_delete_still_removes(self):
        call(self.port, "PUT", "k", b"one")
        self.assertEqual(call(self.port, "DELETE", "k")[0], 204)
        self.assertEqual(call(self.port, "GET", "k")[0], 404)

    def upload(self, key, parts, inm=True):
        _, _, x = call(self.port, "POST", f"{key}?uploads")
        uid = x.split(b"<UploadId>")[1].split(b"</UploadId>")[0].decode()
        tags = [call(self.port, "PUT", f"{key}?partNumber={i + 1}&uploadId={uid}", p)[1]["ETag"] for i, p in enumerate(parts)]
        body = "<CompleteMultipartUpload>" + "".join(
            f"<Part><PartNumber>{i + 1}</PartNumber><ETag>{t}</ETag></Part>" for i, t in enumerate(tags)) + "</CompleteMultipartUpload>"
        h = {"If-None-Match": "*"} if inm else {}
        return uid, call(self.port, "POST", f"{key}?uploadId={uid}", body.encode(), h)

    def test_a_create_only_completion_creates_then_is_refused(self):
        _, (code, _, _) = self.upload("mp", [b"aa", b"bb"])
        self.assertEqual(code, 200)
        self.assertEqual(call(self.port, "GET", "mp")[2], b"aabb")
        uid, (code, _, _) = self.upload("mp", [b"zz"])
        self.assertEqual(code, 412)
        self.assertEqual(call(self.port, "GET", "mp")[2], b"aabb", "a refused completion leaves the object")
        self.assertEqual(call(self.port, "DELETE", f"mp?uploadId={uid}")[0], 204, "the open upload is abortable")
        self.assertEqual(call(self.port, "DELETE", f"mp?uploadId={uid}")[0], 404)
        self.assertEqual([r["op"] for r in self.journal()], ["put"], "one completed upload is one journalled put")


if __name__ == "__main__":
    unittest.main()
