//! One S3 general purpose bucket, as the REST API answers: what a request finds, and does, at the instant it lands.
//!
//! The production `object_store` client talks to this, so its retries, its reading of each status and GlideFS's own multipart and conditional
//! DELETE requests are the real ones. Consistency is S3's since December 2020: strong read-after-write and strong LIST.
use chrono::{DateTime, SecondsFormat, Utc};
use hyper::http::{HeaderMap, Method, header};
use md5::{Digest, Md5};
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};

/// LIST returns at most this many entries at a time (S3: 1,000), small so that every listing has pages other requests can land between.
const PAGE: usize = 3;
/// S3 refuses to complete an upload with a smaller part before its last (`EntityTooSmall`).
const MIN_PART: usize = 5 << 20;

pub struct Request {
    pub method: Method,
    /// Empty for a request on the bucket itself.
    pub key: String,
    pub query: BTreeMap<String, String>,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

#[derive(Default)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(header::HeaderName, String)>,
    pub body: Vec<u8>,
}

/// An error as S3 writes one.
pub fn error(status: u16, code: &str) -> Response {
    Response { status, headers: Vec::new(), body: format!("<Error><Code>{code}</Code></Error>").into_bytes() }
}

fn xml(body: String) -> Response {
    Response { status: 200, headers: Vec::new(), body: body.into_bytes() }
}

struct Object {
    data: Vec<u8>,
    etag: String,
    modified: DateTime<Utc>,
}

struct Upload {
    key: String,
    parts: BTreeMap<u32, Vec<u8>>,
}

#[derive(Default)]
pub struct Bucket {
    objects: BTreeMap<String, Object>,
    uploads: BTreeMap<String, Upload>,
    /// Counts the changes to keys, so a request can tell what happened to its key while it was in flight.
    seq: u64,
    written: BTreeMap<String, u64>,
    deleted: BTreeMap<String, u64>,
    next_upload: u64,
}

/// S3's ETag of a single-part object: the quoted MD5 of its bytes, so identical bytes have one ETag.
fn etag(data: &[u8]) -> String {
    format!("\"{}\"", hex(&Md5::digest(data)))
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

fn unescape(s: &str) -> String {
    s.replace("&quot;", "\"").replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")
}

/// The text of every `<tag>..</tag>`: all the XML a request carries that matters here.
fn tags(body: &str, tag: &str) -> Vec<String> {
    body.split(&format!("<{tag}>")).skip(1).filter_map(|s| s.split_once(&format!("</{tag}>"))).map(|(v, _)| unescape(v)).collect()
}

impl Bucket {
    /// What a request is sent at: [`Self::apply`] compares it with what changed the key since.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn was_written(&self, key: &str) -> bool {
        self.written.contains_key(key)
    }

    fn write(&mut self, key: &str, data: Vec<u8>, etag: String, now: DateTime<Utc>) {
        self.seq += 1;
        self.written.insert(key.to_string(), self.seq);
        self.objects.insert(key.to_string(), Object { data, etag, modified: now });
    }

    fn remove(&mut self, key: &str) {
        if self.objects.remove(key).is_some() {
            self.seq += 1;
            self.deleted.insert(key.to_string(), self.seq);
        }
    }

    /// The refusal of a conditional write of `key` sent at `since`, or `None` if its condition holds.
    ///
    /// S3 may answer 409 `ConditionalRequestConflict` in place of 412 when another write of the key succeeded while this one was in flight, and
    /// answers 409 to a create-only write that a DELETE overtook (S3 User Guide, "Conditional writes"). `conflict` is the seed's choice.
    fn condition(&self, key: &str, since: u64, headers: &HeaderMap, conflict: bool) -> Option<Response> {
        let at = |m: &BTreeMap<String, u64>| conflict && m.get(key).is_some_and(|s| *s > since);
        let conflicted = || error(409, "ConditionalRequestConflict");
        let now = self.objects.get(key);
        if headers.contains_key(header::IF_NONE_MATCH) {
            return match now {
                Some(_) if at(&self.written) => Some(conflicted()),
                Some(_) => Some(error(412, "PreconditionFailed")),
                None => at(&self.deleted).then(conflicted),
            };
        }
        let want = headers.get(header::IF_MATCH)?;
        match now {
            Some(o) if o.etag.as_bytes() == want.as_bytes() => None,
            Some(_) if at(&self.written) => Some(conflicted()),
            Some(_) => Some(error(412, "PreconditionFailed")),
            None if at(&self.deleted) => Some(conflicted()),
            None => Some(error(404, "NoSuchKey")),
        }
    }

    /// Check and apply `r`, sent at `since`, in one step.
    pub fn apply(&mut self, r: &Request, since: u64, now: DateTime<Utc>, conflict: bool) -> Response {
        let upload = r.query.get("uploadId");
        match r.method {
            Method::GET if r.key.is_empty() => self.list(&r.query),
            Method::GET | Method::HEAD => self.get(r),
            Method::PUT if upload.is_some() => self.put_part(r),
            Method::PUT => {
                if let Some(refused) = self.condition(&r.key, since, &r.headers, conflict) {
                    return refused;
                }
                let tag = etag(&r.body);
                self.write(&r.key, r.body.clone(), tag.clone(), now);
                Response { status: 200, headers: vec![(header::ETAG, tag)], body: Vec::new() }
            }
            Method::POST if r.query.contains_key("delete") => {
                let keys = tags(&String::from_utf8_lossy(&r.body), "Key");
                keys.iter().for_each(|k| self.remove(k));
                xml(format!("<DeleteResult>{}</DeleteResult>", keys.iter().map(|k| format!("<Deleted><Key>{}</Key></Deleted>", escape(k))).collect::<String>()))
            }
            Method::POST if r.query.contains_key("uploads") => {
                self.next_upload += 1;
                let id = format!("upload-{}", self.next_upload);
                self.uploads.insert(id.clone(), Upload { key: r.key.clone(), parts: BTreeMap::new() });
                xml(format!("<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"))
            }
            Method::POST if upload.is_some() => self.complete(r, since, now, conflict),
            Method::DELETE if upload.is_some() => match self.uploads.remove(&r.query["uploadId"]) {
                Some(_) => Response { status: 204, ..Response::default() },
                None => error(404, "NoSuchUpload"),
            },
            Method::DELETE => {
                // A DELETE without a condition answers 204 whether or not the key was there.
                if r.headers.contains_key(header::IF_MATCH)
                    && let Some(refused) = self.condition(&r.key, since, &r.headers, false)
                {
                    return refused;
                }
                self.remove(&r.key);
                Response { status: 204, ..Response::default() }
            }
            _ => error(501, "NotImplemented"),
        }
    }

    fn get(&self, r: &Request) -> Response {
        let Some(o) = self.objects.get(&r.key) else { return error(404, "NoSuchKey") };
        let is = |h| r.headers.get(h).map(|v| v.as_bytes() == o.etag.as_bytes());
        if is(header::IF_MATCH) == Some(false) {
            return error(412, "PreconditionFailed");
        }
        if is(header::IF_NONE_MATCH) == Some(true) {
            return Response { status: 304, headers: vec![(header::ETAG, o.etag.clone())], body: Vec::new() };
        }
        let len = o.data.len();
        let mut headers = vec![(header::ETAG, o.etag.clone()), (header::LAST_MODIFIED, o.modified.to_rfc2822())];
        let (status, from, to) = match r.headers.get(header::RANGE).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("bytes=")) {
            None => (200, 0, len),
            Some(range) => {
                let (a, b) = range.split_once('-').unwrap_or((range, ""));
                let (from, to) = match (a.parse::<usize>(), b.parse::<usize>()) {
                    (Ok(a), Ok(b)) => (a, len.min(b + 1)),
                    (Ok(a), Err(_)) => (a, len),
                    // a suffix: the last `b` bytes
                    (Err(_), b) => (len.saturating_sub(b.unwrap_or(0)), len),
                };
                if from >= to {
                    return error(416, "InvalidRange");
                }
                headers.push((header::CONTENT_RANGE, format!("bytes {from}-{}/{len}", to - 1)));
                (206, from, to)
            }
        };
        headers.push((header::CONTENT_LENGTH, (to - from).to_string()));
        let body = if r.method == Method::HEAD { Vec::new() } else { o.data[from..to].to_vec() };
        Response { status, headers, body }
    }

    /// ListObjectsV2: each page is its own request, so a key written between two pages may or may not appear.
    fn list(&self, query: &BTreeMap<String, String>) -> Response {
        let prefix = query.get("prefix").map_or("", String::as_str);
        let delimiter = query.get("delimiter");
        // The continuation token is the last entry of the page before: a key, or a common prefix, whose keys are all behind it.
        let after = query.get("continuation-token").or_else(|| query.get("start-after"));
        let behind = |k: &str| delimiter.is_some() && after.is_some_and(|a| a.ends_with('/') && k.starts_with(a.as_str()));
        let range = (after.map_or(Unbounded, |a| Excluded(a.clone())), Unbounded);
        let mut entries = self.objects.range::<String, _>(range).filter(|(k, _)| k.starts_with(prefix) && !behind(k)).peekable();
        let (mut body, mut n, mut last) = (String::new(), 0, String::new());
        while n < PAGE {
            let Some((k, o)) = entries.next() else { break };
            match delimiter.and_then(|d| k[prefix.len()..].find(d.as_str())) {
                Some(at) => {
                    let common = &k[..prefix.len() + at + 1];
                    while entries.peek().is_some_and(|(k, _)| k.starts_with(common)) {
                        entries.next();
                    }
                    body += &format!("<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", escape(common));
                    last = common.to_string();
                }
                None => {
                    let modified = o.modified.to_rfc3339_opts(SecondsFormat::Millis, true);
                    body += &format!(
                        "<Contents><Key>{}</Key><Size>{}</Size><LastModified>{modified}</LastModified><ETag>{}</ETag></Contents>",
                        escape(k),
                        o.data.len(),
                        escape(&o.etag)
                    );
                    last = k.clone();
                }
            }
            n += 1;
        }
        if entries.peek().is_some() {
            body += &format!("<NextContinuationToken>{}</NextContinuationToken>", escape(&last));
        }
        xml(format!("<ListBucketResult>{body}</ListBucketResult>"))
    }

    /// Parts are no object: nothing reads or lists them until the upload completes.
    fn put_part(&mut self, r: &Request) -> Response {
        let Some(u) = self.uploads.get_mut(&r.query["uploadId"]) else { return error(404, "NoSuchUpload") };
        let Some(n) = r.query.get("partNumber").and_then(|n| n.parse().ok()) else { return error(400, "InvalidArgument") };
        u.parts.insert(n, r.body.clone());
        Response { status: 200, headers: vec![(header::ETAG, etag(&r.body))], body: Vec::new() }
    }

    /// The condition of a create-only completion is tested here, not at the start of the upload. A refused upload stays open; a completed one is
    /// gone, so completing twice answers `NoSuchUpload`.
    fn complete(&mut self, r: &Request, since: u64, now: DateTime<Utc>, conflict: bool) -> Response {
        let id = &r.query["uploadId"];
        let Some(u) = self.uploads.get(id) else { return error(404, "NoSuchUpload") };
        let body = String::from_utf8_lossy(&r.body);
        let (numbers, etags) = (tags(&body, "PartNumber"), tags(&body, "ETag"));
        let mut data = Vec::new();
        let mut digests = Vec::new();
        for (i, (number, tag)) in numbers.iter().zip(&etags).enumerate() {
            let Some(part) = number.parse().ok().and_then(|n: u32| u.parts.get(&n)).filter(|p| etag(p) == *tag) else { return error(400, "InvalidPart") };
            if i + 1 < numbers.len() && part.len() < MIN_PART {
                return error(400, "EntityTooSmall");
            }
            data.extend_from_slice(part);
            digests.extend_from_slice(&Md5::digest(part));
        }
        if let Some(refused) = self.condition(&u.key, since, &r.headers, conflict) {
            return refused;
        }
        // A multipart object's ETag is the MD5 of its parts' MD5s and their number, not of its bytes.
        let tag = format!("\"{}-{}\"", hex(&Md5::digest(&digests)), numbers.len());
        let key = u.key.clone();
        self.uploads.remove(id);
        self.write(&key, data, tag.clone(), now);
        xml(format!("<CompleteMultipartUploadResult><ETag>{}</ETag></CompleteMultipartUploadResult>", escape(&tag)))
    }
}
