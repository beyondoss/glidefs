//! The production `ObjectMetaStore::s3` over a stub S3 server that misbehaves the way S3 does: a conditional PUT that APPLIES and
//! answers 500 (then 412 to a retry: what `object_store`'s default retry turns into "not applied"), a create refused 409 while the key is
//! absent (ConditionalRequestConflict), a 403. The metastore client makes one attempt per call, so none of these is read as a refusal of a
//! write that applied. Red under `mut_metastore_retries` (the default retry policy).
use bytes::Bytes;
use crate::metastore::objects::ObjectMetaStore;
use crate::metastore::{Cas, Created, Failure, MetaStore};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct Obj {
    body: Vec<u8>,
    etag: u64,
    puts: u64,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Ok,
    /// The next conditional PUT applies and answers 500; later ones behave.
    Apply500,
    /// A create-only PUT is refused 409 without applying.
    Create409,
    /// This many more PUTs are answered 429; `true`: the first of them applies all the same.
    Throttled(u32, bool),
    Forbidden,
}

async fn serve(listener: tokio::net::TcpListener, st: Arc<Mutex<Option<Obj>>>, mode: Arc<Mutex<Mode>>) {
    loop {
        let (mut c, _) = listener.accept().await.unwrap();
        let (st, mode) = (st.clone(), mode.clone());
        tokio::spawn(async move {
            loop {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 8192];
                let head_end;
                loop {
                    let n = match c.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        head_end = p + 4;
                        break;
                    }
                }
                let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                let hdr = |name: &str| head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.trim().eq_ignore_ascii_case(name).then(|| v.trim().to_string())
                });
                let len: usize = hdr("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
                while buf.len() < head_end + len {
                    let n = match c.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = buf[head_end..head_end + len].to_vec();
                let method = head.split(' ').next().unwrap_or("").to_string();
                let m = *mode.lock().unwrap();
                let (status, etag) = {
                    let mut g = st.lock().unwrap();
                    let cur = g.as_ref().map(|o| format!("\"{}\"", o.etag));
                    let throttled = match m {
                        Mode::Throttled(n, applies) if method == "PUT" && n > 0 => {
                            *mode.lock().unwrap() = Mode::Throttled(n - 1, false);
                            Some(applies)
                        }
                        _ => None,
                    };
                    if throttled == Some(false) {
                        (429, None)
                    } else if m == Mode::Forbidden {
                        (403, None)
                    } else {
                        match method.as_str() {
                            "PUT" => {
                                let create = hdr("if-none-match").is_some();
                                let ok = match (create, hdr("if-match")) {
                                    (true, _) => cur.is_none(),
                                    (_, Some(e)) => cur.as_deref() == Some(e.as_str()),
                                    _ => true,
                                };
                                if create && m == Mode::Create409 {
                                    (409, None)
                                } else if !ok {
                                    (if cur.is_none() && hdr("if-match").is_some() { 404 } else { 412 }, None)
                                } else {
                                    let o = g.get_or_insert_with(Obj::default);
                                    o.puts += 1;
                                    o.etag = o.puts + 100;
                                    o.body = body;
                                    if throttled == Some(true) {
                                        (429, None)
                                    } else if m == Mode::Apply500 {
                                        *mode.lock().unwrap() = Mode::Ok;
                                        (500, None)
                                    } else {
                                        (200, Some(format!("\"{}\"", o.etag)))
                                    }
                                }
                            }
                            "HEAD" => match cur {
                                Some(e) => (200, Some(e)),
                                None => (404, None),
                            },
                            _ => (500, None),
                        }
                    }
                };
                let mut resp = format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\n");
                if let Some(e) = etag {
                    resp.push_str(&format!("etag: {e}\r\n"));
                }
                resp.push_str("\r\n");
                if c.write_all(resp.as_bytes()).await.is_err() {
                    return;
                }
            }
        });
    }
}

async fn stub() -> (ObjectMetaStore, Arc<Mutex<Option<Obj>>>, Arc<Mutex<Mode>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (st, mode) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(Mode::Ok)));
    tokio::spawn(serve(listener, st.clone(), mode.clone()));
    let url: url::Url = "s3://b/pool".parse().unwrap();
    let opts = vec![
        ("aws_endpoint".to_string(), format!("http://127.0.0.1:{port}")),
        ("aws_allow_http".to_string(), "true".to_string()),
        ("aws_access_key_id".to_string(), "k".to_string()),
        ("aws_secret_access_key".to_string(), "s".to_string()),
        ("aws_region".to_string(), "us-east-1".to_string()),
        ("aws_virtual_hosted_style_request".to_string(), "false".to_string()),
    ];
    (ObjectMetaStore::open(&url, opts, None, None).expect("the production constructor"), st, mode)
}

/// A conditional write that applied and answered 5xx is `Ambiguous`, never `Precondition` (the retry's 412) and never `AlreadyExists`.
#[tokio::test]
async fn a_conditional_write_that_applied_then_answered_5xx_is_ambiguous() {
    let (m, st, mode) = stub().await;
    let Created::Created(e1) = m.create("k", Bytes::from_static(b"one")).await.expect("create") else { panic!("create") };
    *mode.lock().unwrap() = Mode::Apply500;
    let r = m.put_if("k", &e1, Bytes::from_static(b"two")).await;
    assert_eq!(st.lock().unwrap().as_ref().unwrap().body, b"two", "the conditional PUT applied");
    assert!(matches!(r, Err(Failure::Ambiguous(_))), "an applied write answered {r:?}");
    // the same for a create: it applied, the answer was lost
    let (m, st, mode) = stub().await;
    *mode.lock().unwrap() = Mode::Apply500;
    let r = m.create("c", Bytes::from_static(b"one")).await;
    assert!(st.lock().unwrap().is_some(), "the create applied");
    assert!(matches!(r, Err(Failure::Ambiguous(_))), "an applied create answered {r:?}");
}

/// A 409 on a create whose key is absent is `DeletedConcurrently`; a refusal with the key present is `AlreadyExists`.
#[tokio::test]
async fn a_create_refused_with_the_key_absent_is_deleted_concurrently_not_already_exists() {
    let (m, _st, mode) = stub().await;
    *mode.lock().unwrap() = Mode::Create409;
    assert_eq!(m.create("k", Bytes::from_static(b"one")).await, Ok(Created::DeletedConcurrently));
    *mode.lock().unwrap() = Mode::Ok;
    assert!(matches!(m.create("k", Bytes::from_static(b"one")).await, Ok(Created::Created(_))));
    assert_eq!(m.create("k", Bytes::from_static(b"two")).await, Ok(Created::AlreadyExists));
    assert!(matches!(m.put_if("k", "\"stale\"", Bytes::from_static(b"x")).await, Ok(Cas::Precondition)));
}

/// A 403 is a refusal (it did not apply and no retry fixes it), not an ambiguity the startup probe would wait on for ever.
#[tokio::test]
async fn a_403_is_refused_and_the_probe_exits_at_once() {
    let (m, _st, mode) = stub().await;
    *mode.lock().unwrap() = Mode::Forbidden;
    assert!(matches!(m.create("k", Bytes::from_static(b"one")).await, Err(Failure::Refused(_))));
    let q = std::time::Duration::from_millis(1);
    let r = tokio::time::timeout(std::time::Duration::from_secs(10), crate::metastore::probe::startup(&m, "dir", q, q)).await;
    assert!(matches!(r, Ok(Err(_))), "the probe must fail closed at once: {r:?}");
}

/// A throttled write (429) waits and goes again. A repeat refused by the first send's own landing is `Ambiguous`, never "not applied"; a store that
/// keeps throttling is `Ambiguous` too, inside the bound of one head write.
#[tokio::test]
async fn a_throttled_head_write_goes_again_and_never_disowns_its_own_landing() {
    let (m, st, mode) = stub().await;
    *mode.lock().unwrap() = Mode::Throttled(2, false);
    let Ok(Created::Created(e1)) = m.create("k", Bytes::from_static(b"one")).await else { panic!("a create throttled twice") };
    *mode.lock().unwrap() = Mode::Throttled(3, false);
    let Ok(Cas::Put(e2)) = m.put_if("k", &e1, Bytes::from_static(b"two")).await else { panic!("a write throttled three times") };
    assert_eq!(st.lock().unwrap().as_ref().unwrap().puts, 2);
    // Never repeated: a refusal with no throttle before it is a refusal.
    assert_eq!(m.put_if("k", &e1, Bytes::from_static(b"old")).await, Ok(Cas::Precondition));
    *mode.lock().unwrap() = Mode::Throttled(1, true);
    let r = m.put_if("k", &e2, Bytes::from_static(b"three")).await;
    assert_eq!(st.lock().unwrap().as_ref().unwrap().body, b"three", "the throttled write landed");
    assert!(matches!(r, Err(Failure::Ambiguous(_))), "a write that landed answered {r:?}");
    let (m, st, mode) = stub().await;
    *mode.lock().unwrap() = Mode::Throttled(1, true);
    let r = m.create("c", Bytes::from_static(b"one")).await;
    assert!(st.lock().unwrap().is_some(), "the throttled create landed");
    assert!(matches!(r, Err(Failure::Ambiguous(_))), "a create that landed answered {r:?}");
    *mode.lock().unwrap() = Mode::Throttled(u32::MAX, false);
    let began = std::time::Instant::now();
    assert!(matches!(m.create("d", Bytes::from_static(b"one")).await, Err(Failure::Ambiguous(_))));
    assert!(began.elapsed() < crate::metastore::HEAD_WRITE_TIMEOUT, "{:?}", began.elapsed());
}
