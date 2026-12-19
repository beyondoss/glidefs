"""A path-style S3 stub with conditional writes, for the crash-replay harness.

Why not MinIO: the harness needs (1) every store mutation placed in the dm-log-writes log in the order the daemon
saw it (so a crash point has an exact S3 state), and (2) an optional delay, so the rotation -> upload window is
wide enough to hit. `mark` is called under the state lock BEFORE the mutation is applied and the response sent,
so anything the daemon did after a response is after that mark in the log.

Supports what glidefs's object_store client issues for small packs: PUT (If-None-Match: *, If-Match), GET (Range),
HEAD, DELETE (If-Match: 412 at a stale ETag, 404 for an absent key, as S3 answers), bulk delete, copy, ListObjectsV2, and
multipart (create, part, create-only completion with If-None-Match: *, abort). The daemon's startup store probe
(`store_probe`, C3 conditional delete, C1-mp create-only completion) refuses a store without them. A completed multipart
upload is journalled as one `put`, like any other object write.
"""
import hashlib
import json
import os
import random
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse
from xml.sax.saxutils import escape

LM = "Thu, 01 Jan 2026 00:00:00 GMT"
LM_ISO = "2026-01-01T00:00:00.000Z"


class State:
    def __init__(self, mark=None, journal_dir=None, delay=0.0, fault_rate=0.0, fault_seed=1):
        self.lock = threading.Lock()
        self.objs = {}      # key -> bytes
        self.uploads = {}   # upload id -> (key, {part number: bytes})
        self.next_upload = 0
        self.mark = mark
        self.n = 0
        self.jdir = journal_dir
        self.jl = open(os.path.join(journal_dir, "ops.jsonl"), "a") if journal_dir else None
        self.delay = delay
        self.fault_rate = fault_rate  # fraction of requests answered 503 SlowDown before any state change
        self.rng = random.Random(fault_seed)
        self.faults = 0

    def fault(self):
        """True when this request is to be failed with a 503. Decided before the request touches the store or the
        journal, so a faulted request leaves no mark in the log: the daemon sees an error and no effect."""
        if not self.fault_rate:
            return False
        with self.lock:
            hit = self.rng.random() < self.fault_rate
            self.faults += hit
        return hit

    @staticmethod
    def etag(b):
        return '"' + hashlib.md5(b).hexdigest() + '"'

    def journal(self, op, key, data=None):
        """Call under the lock, before applying: marks the log, then records the op."""
        self.n += 1
        if self.mark:
            self.mark(f"s3:{self.n}")
        if self.jl:
            if data is not None:
                with open(os.path.join(self.jdir, str(self.n)), "wb") as f:
                    f.write(data)
            self.jl.write(json.dumps({"n": self.n, "op": op, "key": key, "data": data is not None}) + "\n")
            self.jl.flush()

    def apply_journal(self, jdir, cut):
        """Rebuild the state of the first `cut` journalled ops."""
        ops = [json.loads(l) for l in open(os.path.join(jdir, "ops.jsonl"))]
        ops.sort(key=lambda r: r["n"])
        for r in ops[:cut]:
            if r["op"] in ("put", "copy"):
                self.objs[r["key"]] = open(os.path.join(jdir, str(r["n"])), "rb").read()
            elif r["op"] == "del":
                self.objs.pop(r["key"], None)


def make_handler(st, bucket):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _send(self, code, body=b"", headers=None):
            self.send_response(code)
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            if "Content-Length" not in (headers or {}):
                self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _err(self, code, name):
            self._send(code, f"<?xml version=\"1.0\"?><Error><Code>{name}</Code><Message>{name}</Message></Error>".encode(),
                       {"Content-Type": "application/xml"})

        def _faulted(self):
            if not st.fault():
                return False
            self._err(503, "SlowDown")
            return True

        def _key(self):
            u = urlparse(self.path)
            p = unquote(u.path).lstrip("/")
            b, _, k = p.partition("/")
            return b, k, parse_qs(u.query, keep_blank_values=True)

        def _body(self):
            if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                out = b""
                while True:
                    n = int(self.rfile.readline().strip().split(b";")[0], 16)
                    if n == 0:
                        self.rfile.readline()
                        return out
                    out += self.rfile.read(n)
                    self.rfile.readline()
            n = int(self.headers.get("Content-Length", 0))
            return self.rfile.read(n) if n else b""

        def do_PUT(self):
            b, k, q = self._key()
            data = self._body()
            if self._faulted():
                return
            if st.delay:
                time.sleep(st.delay)
            src = self.headers.get("x-amz-copy-source")
            if "partNumber" in q and "uploadId" in q:
                with st.lock:
                    up = st.uploads.get(q["uploadId"][0])
                    if up is None:
                        return self._err(404, "NoSuchUpload")
                    up[1][int(q["partNumber"][0])] = data
                return self._send(200, b"", {"ETag": st.etag(data)})
            with st.lock:
                if src:
                    sk = unquote(src).lstrip("/").partition("/")[2]
                    if sk not in st.objs:
                        return self._err(404, "NoSuchKey")
                    if self.headers.get("x-amz-copy-source-if-none-match") == "*" and False:
                        pass
                    data = st.objs[sk]
                    op = "copy"
                else:
                    op = "put"
                inm, im = self.headers.get("If-None-Match"), self.headers.get("If-Match")
                if inm == "*" and k in st.objs:
                    return self._err(412, "PreconditionFailed")
                if im is not None and (k not in st.objs or st.etag(st.objs[k]) != im):
                    return self._err(412, "PreconditionFailed")
                st.journal(op, k, data)
                st.objs[k] = data
                et = st.etag(data)
            if src:
                self._send(200, f"<CopyObjectResult><ETag>{escape(et)}</ETag></CopyObjectResult>".encode(),
                           {"ETag": et, "Content-Type": "application/xml"})
            else:
                self._send(200, b"", {"ETag": et})

        def do_GET(self):
            b, k, q = self._key()
            if self._faulted():
                return
            if not k:
                return self._list(q)
            with st.lock:
                data = st.objs.get(k)
            if data is None:
                return self._err(404, "NoSuchKey")
            h = {"ETag": st.etag(data), "Last-Modified": LM, "Accept-Ranges": "bytes",
                 "Content-Type": "application/octet-stream"}
            rg = self.headers.get("Range")
            if rg:
                m = re.match(r"bytes=(\d*)-(\d*)", rg)
                a, e = m.group(1), m.group(2)
                if a == "":
                    a, e = max(0, len(data) - int(e)), len(data) - 1
                else:
                    a, e = int(a), min(int(e) if e else len(data) - 1, len(data) - 1)
                if a >= len(data):
                    return self._err(416, "InvalidRange")
                part = data[a:e + 1]
                h["Content-Range"] = f"bytes {a}-{e}/{len(data)}"
                return self._send(206, part, h)
            self._send(200, data, h)

        def do_HEAD(self):
            b, k, q = self._key()
            if st.fault():
                return self._send(503, b"", {"Content-Length": "0"})
            with st.lock:
                data = st.objs.get(k)
            if data is None:
                return self._send(404, b"", {"Content-Length": "0"})
            self._send(200, b"", {"ETag": st.etag(data), "Last-Modified": LM, "Content-Length": str(len(data)),
                                  "Accept-Ranges": "bytes"})

        def do_DELETE(self):
            b, k, q = self._key()
            if self._faulted():
                return
            if "uploadId" in q:  # AbortMultipartUpload
                with st.lock:
                    if st.uploads.pop(q["uploadId"][0], None) is None:
                        return self._err(404, "NoSuchUpload")
                return self._send(204, b"", {"Content-Length": "0"})
            im = self.headers.get("If-Match")
            with st.lock:
                if im is not None and k in st.objs and st.etag(st.objs[k]) != im:
                    return self._err(412, "PreconditionFailed")  # a stale ETag: refused, the object stays
                if im is not None and k not in st.objs:
                    return self._err(404, "NoSuchKey")
                if k in st.objs:
                    st.journal("del", k)
                    del st.objs[k]
            self._send(204, b"", {"Content-Length": "0"})

        def do_POST(self):
            b, k, q = self._key()
            body = self._body()
            if self._faulted():
                return
            if "delete" in q:
                keys = re.findall(rb"<Key>(.*?)</Key>", body)
                out = []
                with st.lock:
                    for kb in keys:
                        kk = kb.decode()
                        if kk in st.objs:
                            st.journal("del", kk)
                            del st.objs[kk]
                        out.append(f"<Deleted><Key>{escape(kk)}</Key></Deleted>")
                return self._send(200, ("<DeleteResult>" + "".join(out) + "</DeleteResult>").encode(),
                                  {"Content-Type": "application/xml"})
            if "uploads" in q:  # CreateMultipartUpload
                with st.lock:
                    st.next_upload += 1
                    uid = f"up{st.next_upload}"
                    st.uploads[uid] = (k, {})
                return self._send(200, (f"<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{escape(k)}</Key>"
                                        f"<UploadId>{uid}</UploadId></InitiateMultipartUploadResult>").encode(),
                                  {"Content-Type": "application/xml"})
            if "uploadId" in q:  # CompleteMultipartUpload
                with st.lock:
                    up = st.uploads.get(q["uploadId"][0])
                    if up is None or up[0] != k:
                        return self._err(404, "NoSuchUpload")
                    if self.headers.get("If-None-Match") == "*" and k in st.objs:
                        return self._err(412, "PreconditionFailed")  # the upload stays open for the caller's abort
                    im = self.headers.get("If-Match")
                    if im is not None and (k not in st.objs or st.etag(st.objs[k]) != im):
                        return self._err(412, "PreconditionFailed")
                    nums = [int(n) for n in re.findall(rb"<PartNumber>(\d+)</PartNumber>", body)]
                    if not nums or any(n not in up[1] for n in nums):
                        return self._err(400, "InvalidPart")
                    data = b"".join(up[1][n] for n in nums)
                    st.journal("put", k, data)
                    st.objs[k] = data
                    del st.uploads[q["uploadId"][0]]
                    et = st.etag(data)
                return self._send(200, (f"<CompleteMultipartUploadResult><Key>{escape(k)}</Key>"
                                        f"<ETag>{escape(et)}</ETag></CompleteMultipartUploadResult>").encode(),
                                  {"Content-Type": "application/xml"})
            self._err(501, "NotImplemented")

        def _list(self, q):
            prefix = q.get("prefix", [""])[0]
            delim = q.get("delimiter", [""])[0]
            start = q.get("continuation-token", q.get("start-after", [""]))[0]
            with st.lock:
                keys = sorted(k for k in st.objs if k.startswith(prefix) and k > start)
                sizes = {k: len(st.objs[k]) for k in keys}
                ets = {k: st.etag(st.objs[k]) for k in keys}
            contents, prefixes = [], []
            for k in keys:
                rest = k[len(prefix):]
                if delim and delim in rest:
                    p = prefix + rest.split(delim)[0] + delim
                    if p not in prefixes:
                        prefixes.append(p)
                else:
                    contents.append(k)
            x = ["<?xml version=\"1.0\"?><ListBucketResult>", f"<Name>{bucket}</Name><IsTruncated>false</IsTruncated>",
                 f"<KeyCount>{len(contents) + len(prefixes)}</KeyCount>"]
            for k in contents:
                x.append(f"<Contents><Key>{escape(k)}</Key><LastModified>{LM_ISO}</LastModified>"
                         f"<ETag>{escape(ets[k])}</ETag><Size>{sizes[k]}</Size></Contents>")
            for p in prefixes:
                x.append(f"<CommonPrefixes><Prefix>{escape(p)}</Prefix></CommonPrefixes>")
            x.append("</ListBucketResult>")
            self._send(200, "".join(x).encode(), {"Content-Type": "application/xml"})

    return H


def serve(state, port, bucket="crash"):
    class Srv(ThreadingHTTPServer):
        def handle_error(self, request, client_address):  # a killed daemon resets its connections: not news
            pass

    srv = Srv(("127.0.0.1", port), make_handler(state, bucket))
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv
