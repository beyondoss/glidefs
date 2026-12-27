//! Azure Blob: `DELETE` with `If-Match`, and block uploads committed by `Put Block List` with `If-None-Match: *` (`object_store`'s own commit is
//! unconditional). Requests are signed by the store's own credentials (`AzureAuthorizer`) and go over its HTTP client.
use super::DeleteTry;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use http::header::{CONTENT_LENGTH, ETAG, IF_MATCH, IF_NONE_MATCH};
use object_store::azure::{AzureAuthorizer, MicrosoftAzure};
use object_store::client::{HttpClient, HttpRequest, HttpRequestBody};
use object_store::path::Path;
use object_store::{Error, MultipartUpload, PutPayload, PutResult, UploadPart};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use url::Url;

#[derive(Clone, Debug)]
pub struct AzureOps {
    store: Arc<MicrosoftAzure>,
    account: String,
    /// The container's own URL: `https://<account>.blob.core.windows.net/<container>`.
    container: Url,
    http: HttpClient,
}

fn azure_err(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic { store: "MicrosoftAzure", source: e.into() }
}

impl AzureOps {
    pub fn new(store: Arc<MicrosoftAzure>, account: String, container: Url, http: HttpClient) -> Self {
        Self { store, account, container, http }
    }

    pub(crate) fn store(&self) -> &MicrosoftAzure {
        &self.store
    }

    fn url(&self, key: &Path) -> Result<Url, String> {
        let mut url = self.container.clone();
        url.path_segments_mut().map_err(|()| "the container URL takes no path".to_string())?.extend(key.parts());
        Ok(url)
    }

    /// One signed request: the status, the blob's new ETag, and Azure's own error code.
    async fn send(
        &self,
        method: http::Method,
        key: &Path,
        query: &[(&str, &str)],
        headers: &[(http::HeaderName, &str)],
        body: HttpRequestBody,
    ) -> Result<(u16, Option<String>, Option<String>), String> {
        let credential = self.store.credentials().get_credential().await.map_err(|e| e.to_string())?;
        let mut url = self.url(key)?;
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let len = body.content_length();
        let mut req = HttpRequest::new(body);
        *req.method_mut() = method;
        *req.uri_mut() = url.as_str().parse().map_err(|e: http::uri::InvalidUri| e.to_string())?;
        // Signed, so set before the signature is made.
        req.headers_mut().insert(CONTENT_LENGTH, http::HeaderValue::from(len));
        for (k, v) in headers {
            req.headers_mut().insert(k.clone(), http::HeaderValue::from_str(v).map_err(|e| e.to_string())?);
        }
        AzureAuthorizer::new(&credential, &self.account).authorize(&mut req);
        let resp = self.http.execute(req).await.map_err(|e| e.to_string())?;
        let text = |name: &str| resp.headers().get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
        Ok((resp.status().as_u16(), text(ETAG.as_str()), text("x-ms-error-code")))
    }

    pub(super) async fn delete_once(&self, key: &Path, etag: &str) -> DeleteTry {
        // Mutation: the version is not asked for, so the delete is unconditional.
        let cond: &[(http::HeaderName, &str)] = if cfg!(feature = "mut_sweep_ignores_version") { &[] } else { &[(IF_MATCH, etag)] };
        let (status, _, code) = self.send(http::Method::DELETE, key, &[], cond, Bytes::new().into()).await?;
        Ok(match (status, code.as_deref()) {
            // 404 is the blob's absence only when Azure says so: a missing container is a fault, never "gone".
            (404, Some("BlobNotFound")) => Ok(true),
            (200 | 202, _) => Ok(true),
            (412, _) => Ok(false),
            (s, _) => Err(s),
        })
    }

    /// Blocks are staged under a name of this upload's own, so two uploads of one key never mix their blocks.
    pub(super) fn begin_create_only(&self, key: &Path) -> AzureUpload {
        AzureUpload { ops: self.clone(), key: key.clone(), id: rand::random(), next: 0, landed: Arc::new(AtomicU32::new(0)) }
    }
}

/// A block upload whose commit creates the blob or refuses (`AlreadyExists`). Azure drops blocks nobody commits within a week, and has no
/// call that drops them sooner, so `abort` sends nothing.
#[derive(Debug)]
pub struct AzureUpload {
    ops: AzureOps,
    key: Path,
    id: u64,
    next: u32,
    landed: Arc<AtomicU32>,
}

fn block_id(upload: u64, part: u32) -> String {
    // Every block id of a blob must have one length.
    BASE64_STANDARD.encode(format!("{upload:016x}{part:08x}"))
}

#[async_trait::async_trait]
impl MultipartUpload for AzureUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let id = block_id(self.id, self.next);
        self.next += 1;
        let (ops, key, landed) = (self.ops.clone(), self.key.clone(), Arc::clone(&self.landed));
        Box::pin(async move {
            let (status, _, code) =
                ops.send(http::Method::PUT, &key, &[("comp", "block"), ("blockid", &id)], &[], data.into()).await.map_err(azure_err)?;
            if status != 201 {
                return Err(azure_err(format!("Put Block returned {status} {}", code.unwrap_or_default())));
            }
            landed.fetch_add(1, Relaxed);
            Ok(())
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let landed = self.landed.load(Relaxed);
        if landed != self.next {
            return Err(azure_err(format!("{landed} of {} blocks landed", self.next)));
        }
        let mut body = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
        for part in 0..self.next {
            body.push_str(&format!("<Uncommitted>{}</Uncommitted>", block_id(self.id, part)));
        }
        body.push_str("</BlockList>");
        let cond: &[(http::HeaderName, &str)] = if cfg!(feature = "mut_multipart_unconditional") { &[] } else { &[(IF_NONE_MATCH, "*")] };
        let (status, e_tag, code) =
            self.ops.send(http::Method::PUT, &self.key, &[("comp", "blocklist")], cond, Bytes::from(body).into()).await.map_err(azure_err)?;
        match status {
            201 => Ok(PutResult { e_tag, version: None }),
            // 409 BlobAlreadyExists is Azure's answer to `If-None-Match: *` over a blob; other 409s (a lease) are failures.
            412 => Err(Error::AlreadyExists { path: self.key.to_string(), source: "Put Block List: the blob exists".into() }),
            409 if code.as_deref() == Some("BlobAlreadyExists") => {
                Err(Error::AlreadyExists { path: self.key.to_string(), source: "Put Block List: the blob exists".into() })
            }
            s => Err(azure_err(format!("Put Block List returned {s} {}", code.unwrap_or_default()))),
        }
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        Ok(())
    }
}
