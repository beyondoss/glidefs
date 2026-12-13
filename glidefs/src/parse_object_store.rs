// Vendored and slightly modified from: https://github.com/apache/arrow-rs-object-store/blob/c0e241eb95a61d52964f3d7741673b91f86db58b/src/parse.rs
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use object_store::ClientOptions;
use object_store::client::{HttpClient, HttpConnector, HttpErrorKind, ReqwestConnector};

/// The object-store client's request timeout when none is configured. `glidefs_kernels::snapshot_owner::STORE_WRITE_SLACK_SECS` is at least
/// the slack's request-timeout terms (`slack_tests`).
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

/// A store config refused at startup: its request timeout is longer than the store write slack was derived from.
#[derive(Debug)]
pub struct StoreConfigRefused {
    pub request_timeout: Duration,
}

impl std::fmt::Display for StoreConfigRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "request_timeout {}s exceeds the {}s the store write slack allows",
            self.request_timeout.as_secs(),
            glidefs_kernels::snapshot_owner::REQUEST_TIMEOUT_SECS
        )
    }
}

impl std::error::Error for StoreConfigRefused {}
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Unable to recognise URL \"{}\"", url)]
    Unrecognised { url: Url },

    #[error(transparent)]
    Path {
        #[from]
        source: object_store::path::Error,
    },
}

impl From<Error> for object_store::Error {
    fn from(e: Error) -> Self {
        Self::Generic {
            store: "URL",
            source: Box::new(e),
        }
    }
}

/// Recognizes various URL formats, identifying the relevant [`ObjectStore`]
///
/// See [`ObjectStoreScheme::parse`] for more details
///
/// # Supported formats:
/// - `file:///path/to/my/file` -> [`LocalFileSystem`]
/// - `memory:///` -> [`InMemory`]
/// - `s3://bucket/path` -> [`AmazonS3`](crate::aws::AmazonS3) (also supports `s3a`)
/// - `gs://bucket/path` -> [`GoogleCloudStorage`](crate::gcp::GoogleCloudStorage)
/// - `az://account/container/path` -> [`MicrosoftAzure`](crate::azure::MicrosoftAzure) (also supports `adl`, `azure`, `abfs`, `abfss`)
/// - `http://mydomain/path` -> [`HttpStore`](crate::http::HttpStore)
/// - `https://mydomain/path` -> [`HttpStore`](crate::http::HttpStore)
///
/// There are also special cases for AWS and Azure for `https://{host?}/path` paths:
/// - `dfs.core.windows.net`, `blob.core.windows.net`, `dfs.fabric.microsoft.com`, `blob.fabric.microsoft.com` -> [`MicrosoftAzure`](crate::azure::MicrosoftAzure)
/// - `amazonaws.com` -> [`AmazonS3`](crate::aws::AmazonS3)
/// - `r2.cloudflarestorage.com` -> [`AmazonS3`](crate::aws::AmazonS3)
///
#[non_exhaustive] // permit new variants
#[derive(Debug, Eq, PartialEq, Clone)]
pub enum ObjectStoreScheme {
    /// Url corresponding to [`LocalFileSystem`]
    Local,
    /// Url corresponding to [`InMemory`]
    Memory,
    /// Url corresponding to [`AmazonS3`](crate::aws::AmazonS3)
    AmazonS3,
    /// Url corresponding to [`GoogleCloudStorage`](crate::gcp::GoogleCloudStorage)
    GoogleCloudStorage,
    /// Url corresponding to [`MicrosoftAzure`](crate::azure::MicrosoftAzure)
    MicrosoftAzure,
    /// Url corresponding to [`HttpStore`](crate::http::HttpStore)
    Http,
}

impl ObjectStoreScheme {
    /// Create an [`ObjectStoreScheme`] from the provided [`Url`]
    ///
    /// Returns the [`ObjectStoreScheme`] and the remaining [`Path`]
    ///
    /// # Example
    /// ```
    /// # use url::Url;
    /// # use object_store::ObjectStoreScheme;
    /// let url: Url = "file:///path/to/my/file".parse().unwrap();
    /// let (scheme, path) = ObjectStoreScheme::parse(&url).unwrap();
    /// assert_eq!(scheme, ObjectStoreScheme::Local);
    /// assert_eq!(path.as_ref(), "path/to/my/file");
    ///
    /// let url: Url = "https://blob.core.windows.net/container/path/to/my/file".parse().unwrap();
    /// let (scheme, path) = ObjectStoreScheme::parse(&url).unwrap();
    /// assert_eq!(scheme, ObjectStoreScheme::MicrosoftAzure);
    /// assert_eq!(path.as_ref(), "path/to/my/file");
    ///
    /// let url: Url = "https://example.com/path/to/my/file".parse().unwrap();
    /// let (scheme, path) = ObjectStoreScheme::parse(&url).unwrap();
    /// assert_eq!(scheme, ObjectStoreScheme::Http);
    /// assert_eq!(path.as_ref(), "path/to/my/file");
    /// ```
    pub fn parse(url: &Url) -> Result<(Self, Path), Error> {
        let strip_bucket = || Some(url.path().strip_prefix('/')?.split_once('/')?.1);

        let (scheme, path) = match (url.scheme(), url.host_str()) {
            ("file", None) => (Self::Local, url.path()),
            ("memory", None) => (Self::Memory, url.path()),
            ("s3" | "s3a", Some(_)) => (Self::AmazonS3, url.path()),
            ("gs", Some(_)) => (Self::GoogleCloudStorage, url.path()),
            ("az", Some(_)) => (Self::MicrosoftAzure, strip_bucket().unwrap_or_default()),
            ("adl" | "azure" | "abfs" | "abfss", Some(_)) => (Self::MicrosoftAzure, url.path()),
            ("http", Some(_)) => (Self::Http, url.path()),
            ("https", Some(host)) => {
                if host.ends_with("dfs.core.windows.net")
                    || host.ends_with("blob.core.windows.net")
                    || host.ends_with("dfs.fabric.microsoft.com")
                    || host.ends_with("blob.fabric.microsoft.com")
                {
                    (Self::MicrosoftAzure, strip_bucket().unwrap_or_default())
                } else if host.ends_with("amazonaws.com") {
                    match host.starts_with("s3") {
                        true => (Self::AmazonS3, strip_bucket().unwrap_or_default()),
                        false => (Self::AmazonS3, url.path()),
                    }
                } else if host.ends_with("r2.cloudflarestorage.com") {
                    (Self::AmazonS3, strip_bucket().unwrap_or_default())
                } else {
                    (Self::Http, url.path())
                }
            }
            _ => return Err(Error::Unrecognised { url: url.clone() }),
        };

        Ok((scheme, Path::from_url_path(path)?))
    }
}

/// Create an [`ObjectStore`] based on the provided `url` and options
///
/// This method can be used to create an instance of one of the provided
/// `ObjectStore` implementations based on the URL scheme (see
/// [`ObjectStoreScheme`] for more details).
///
/// For example
/// * `file:///path/to/my/file` will return a [`LocalFileSystem`] instance
/// * `s3://bucket/path` will return an [`AmazonS3`] instance if the `aws` feature is enabled.
///
/// Arguments:
/// * `url`: The URL to parse
/// * `options`: A list of key-value pairs to pass to the [`ObjectStore`] builder.
///   Note different object stores accept different configuration options, so
///   the options that are read depends on the `url` value. One common pattern
///   is to pass configuration information via process variables using
///   [`std::env::vars`].
///
/// Returns
/// - An [`ObjectStore`] of the corresponding type
/// - The [`Path`] into the [`ObjectStore`] of the addressed resource
///
/// [`AmazonS3`]: https://docs.rs/object_store/0.12.0/object_store/aws/struct.AmazonS3.html
pub fn parse_url_opts<I, K, V>(
    url: &Url,
    options: I,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
) -> Result<(Box<dyn ObjectStore>, Path), object_store::Error>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    parse_url_opts_retry(url, options, connect_timeout, request_timeout, None)
}

/// [`parse_url_opts`] with the S3 client's retry policy named: `Some(config)` replaces `object_store`'s default (10 retries of any 5xx,
/// 429 and 408, whatever the request's idempotency). The metadata store passes `max_retries: 0`: a conditional write that landed and
/// then answered 5xx must not be retried into a 412 that reads as "not applied".
pub fn parse_url_opts_retry<I, K, V>(
    url: &Url,
    options: I,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
    retry: Option<object_store::RetryConfig>,
) -> Result<(Box<dyn ObjectStore>, Path), object_store::Error>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    parse_url_opts_retry_on(
        url,
        options,
        connect_timeout,
        request_timeout,
        retry,
        SharedHttp::default(),
    )
}

/// [`parse_url_opts_retry`] with an S3 store's HTTP client named: the one `http` holds, so a [`s3_conditional_delete_on`] built on the same
/// `http` sends over this store's connection pool.
pub fn parse_url_opts_retry_on<I, K, V>(
    url: &Url,
    options: I,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
    retry: Option<object_store::RetryConfig>,
    http: SharedHttp,
) -> Result<(Box<dyn ObjectStore>, Path), object_store::Error>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    let (scheme, path) = ObjectStoreScheme::parse(url)?;
    let path = Path::parse(path)?;

    // The store write slack (`glidefs_kernels::snapshot_owner::STORE_WRITE_SLACK_SECS`) holds only for a request timeout it was derived from: a
    // config with a longer one is refused here, so no config can break the proof's premise.
    let request_timeout = request_timeout.unwrap_or(DEFAULT_REQUEST_TIMEOUT);
    if !glidefs_kernels::snapshot_owner::store_config_admitted(request_timeout.as_secs()) {
        return Err(object_store::Error::Generic {
            store: "object store config",
            source: Box::new(StoreConfigRefused { request_timeout }),
        });
    }
    let client_options = ClientOptions::default()
        .with_connect_timeout(connect_timeout.unwrap_or(Duration::from_secs(10)))
        .with_timeout(request_timeout);

    let store: Box<dyn ObjectStore> = match scheme {
        ObjectStoreScheme::Local => Box::new(LocalFileSystem::new()),
        ObjectStoreScheme::Memory => Box::new(InMemory::new()),
        ObjectStoreScheme::AmazonS3 => {
            let builder = aws_builder(url, options, client_options, http.clone());
            let region = builder.get_config_value(&object_store::aws::AmazonS3ConfigKey::Region);
            let store = Arc::new(
                match retry {
                    Some(r) => builder.with_retry(r),
                    None => builder,
                }
                .build()?,
            );
            // `build` has asked the connector for the client: the store's own, now shared.
            let client = http.client().ok_or_else(|| object_store::Error::Generic {
                store: "S3",
                source: "the store built no HTTP client".into(),
            })?;
            Box::new(S3CreateOnly::new(store, region, client))
        }
        ObjectStoreScheme::GoogleCloudStorage => {
            let builder = options.into_iter().fold(
                object_store::gcp::GoogleCloudStorageBuilder::new()
                    .with_url(url.to_string())
                    .with_client_options(client_options),
                |builder, (key, value)| match key.as_ref().parse() {
                    Ok(k) => builder.with_config(k, value),
                    Err(_) => builder,
                },
            );
            Box::new(builder.build()?)
        }
        ObjectStoreScheme::MicrosoftAzure => {
            let builder = options.into_iter().fold(
                object_store::azure::MicrosoftAzureBuilder::new()
                    .with_url(url.to_string())
                    .with_client_options(client_options),
                |builder, (key, value)| match key.as_ref().parse() {
                    Ok(k) => builder.with_config(k, value),
                    Err(_) => builder,
                },
            );
            Box::new(builder.build()?)
        }
        s => {
            return Err(object_store::Error::Generic {
                store: "parse_url",
                source: format!("feature for {s:?} not enabled").into(),
            });
        }
    };

    Ok((store, path))
}

fn aws_builder<I, K, V>(
    url: &Url,
    options: I,
    client_options: ClientOptions,
    http: SharedHttp,
) -> object_store::aws::AmazonS3Builder
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    options.into_iter().fold(
        object_store::aws::AmazonS3Builder::new()
            .with_url(url.to_string())
            .with_client_options(client_options)
            .with_http_connector(http),
        |builder, (key, value)| match key.as_ref().parse() {
            Ok(k) => builder.with_config(k, value),
            Err(_) => builder,
        },
    )
}

/// The conditional DELETE for the S3 store `parse_url_opts` builds from the same arguments: `None` for any other scheme, which has none.
pub fn s3_conditional_delete<I, K, V>(
    url: &Url,
    options: I,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
) -> Result<Option<S3Delete>, object_store::Error>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    s3_conditional_delete_on(
        url,
        options,
        connect_timeout,
        request_timeout,
        SharedHttp::default(),
    )
}

/// [`s3_conditional_delete`] for a caller that cannot run without one (the collector, every CLI that builds a `ContentStore`): a store with none is
/// refused here, where the caller is built, not at the first delete.
pub fn required_cond_delete<I, K, V>(
    url: &Url,
    options: I,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
) -> Result<Arc<dyn crate::metastore::CondDelete>, object_store::Error>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    let d = s3_conditional_delete(url, options, connect_timeout, request_timeout)?.ok_or_else(
        || object_store::Error::Generic {
            store: "S3",
            source: "this store has no conditional DELETE: GlideFS needs S3's `If-Match` DELETE"
                .into(),
        },
    )?;
    Ok(Arc::new(d))
}

/// [`s3_conditional_delete`] sending over the HTTP client `http` holds (see [`SharedHttp`]).
pub fn s3_conditional_delete_on<I, K, V>(
    url: &Url,
    options: I,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
    http: SharedHttp,
) -> Result<Option<S3Delete>, object_store::Error>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    let (scheme, _) = ObjectStoreScheme::parse(url)?;
    if !matches!(scheme, ObjectStoreScheme::AmazonS3) {
        return Ok(None);
    }
    let client_options = ClientOptions::default()
        .with_connect_timeout(connect_timeout.unwrap_or(Duration::from_secs(10)))
        .with_timeout(request_timeout.unwrap_or(DEFAULT_REQUEST_TIMEOUT));
    let builder = aws_builder(url, options, client_options, http.clone());
    let region = builder.get_config_value(&object_store::aws::AmazonS3ConfigKey::Region);
    let store = Arc::new(builder.build()?);
    // `build` has asked the connector for the client: the store's own, now shared.
    let client = http.client().ok_or_else(|| object_store::Error::Generic {
        store: "S3",
        source: "the store built no HTTP client".into(),
    })?;
    Ok(Some(S3Delete::new(store, region, client)))
}

/// The HTTP client of an S3 store, held so a [`S3Delete`] can send over it. `object_store` asks its connector for the client once, with the
/// [`ClientOptions`] of the store being built (timeouts, HTTP/1 only, shuffled addresses, no compression); this connector builds it the same way
/// and keeps it, and every store built on the same `SharedHttp` gets that one client. Stores built on one `SharedHttp` must carry the same
/// client options: the first build's win.
#[derive(Clone, Debug, Default)]
pub struct SharedHttp(Arc<std::sync::OnceLock<HttpClient>>);

impl SharedHttp {
    /// The client, once a store has been built on this.
    pub fn client(&self) -> Option<HttpClient> {
        self.0.get().cloned()
    }
}

impl HttpConnector for SharedHttp {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        if let Some(c) = self.0.get() {
            return Ok(c.clone());
        }
        let c = ReqwestConnector::default().connect(options)?;
        // A concurrent first build keeps the winner's client: both are built from the same options.
        Ok(self.0.get_or_init(|| c).clone())
    }
}

static CONDITIONAL_DELETE_TIMEOUTS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Conditional DELETE tries that got no answer within the request timeout (`glidefs_conditional_delete_timeouts_total`).
pub fn conditional_delete_timeouts() -> u64 {
    CONDITIONAL_DELETE_TIMEOUTS.load(std::sync::atomic::Ordering::Relaxed)
}

/// DeleteObject conditioned by `If-Match`, which `object_store` (0.12) has no call for (the same as instd's `state_backup::S3Delete`, which can
/// move here later). The object's URL is the one the store itself would sign (its endpoint, bucket and addressing style, asked of
/// `Signer::signed_url` with the query dropped), the request is signed with the credentials the store holds (`AwsAuthorizer`, the signer its
/// own requests go through) and sent over reqwest. `Ok(false)` is a 412, a newer writer: the object is left to them; a 404 is gone.
#[derive(Clone, Debug)]
pub struct S3Delete {
    store: Arc<object_store::aws::AmazonS3>,
    region: String,
    http: HttpClient,
}

impl S3Delete {
    /// `region` is the one the store was built with (`us-east-1` when it names none). `http` is the store's own client (`SharedHttp`): its
    /// connection pool and its client options, so a request here is one `object_store` would send. Its timeout (the store's `request_timeout`,
    /// default [`DEFAULT_REQUEST_TIMEOUT`]) bounds every request: a DELETE that never answers is a try with no answer, counted in
    /// [`conditional_delete_timeouts`] and repeated.
    pub fn new(
        store: Arc<object_store::aws::AmazonS3>,
        region: Option<String>,
        http: HttpClient,
    ) -> Self {
        Self {
            store,
            region: region.unwrap_or_else(|| "us-east-1".into()),
            http,
        }
    }

    /// The signed request: `DELETE <url>` with `If-Match: <etag>`.
    pub fn request(
        &self,
        url: &Url,
        etag: &str,
        credential: &object_store::aws::AwsCredential,
    ) -> Result<object_store::client::HttpRequest, String> {
        let mut req =
            object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::empty());
        *req.method_mut() = http::Method::DELETE;
        *req.uri_mut() = url
            .as_str()
            .parse()
            .map_err(|e: http::uri::InvalidUri| e.to_string())?;
        // Mutation: the version is not asked for, so the delete is unconditional.
        if !cfg!(feature = "mut_sweep_ignores_version") {
            req.headers_mut().insert(
                http::header::IF_MATCH,
                http::HeaderValue::from_str(etag).map_err(|e| e.to_string())?,
            );
        }
        object_store::aws::AwsAuthorizer::new(credential, "s3", &self.region)
            .authorize(&mut req, None);
        Ok(req)
    }

    async fn object_url(&self, key: &Path) -> Result<Url, String> {
        use object_store::signer::Signer;
        let mut url = self
            .store
            .signed_url(http::Method::GET, key, Duration::from_secs(60))
            .await
            .map_err(|e| e.to_string())?;
        url.set_query(None);
        Ok(url)
    }

    /// Delete `key` only if it is still at `etag`: `Ok(true)` removed or already gone, `Ok(false)` replaced since. This call bypasses `object_store`'s
    /// retry, so a 5xx (S3's 503 SlowDown on a hot prefix) or a transport error is sent again here, signed afresh, after a jittered doubling wait,
    /// `attempts::Site::ConditionalDelete` times at most. Safe to repeat: a delete that applied answers 404 (done). A 412 or any other status is final.
    pub async fn delete_if_match(&self, key: &Path, etag: &str) -> Result<bool, String> {
        use glidefs_kernels::attempts::{
            BACKOFF_START_MS, Next, Site, backoff_after, next_try, status_is_transient,
        };
        let mut failed = 0u32;
        let mut wait = BACKOFF_START_MS;
        loop {
            let (transient, err) = match self.delete_if_match_once(key, etag).await {
                Ok(Ok(done)) => return Ok(done),
                Ok(Err(status)) => (
                    status_is_transient(status),
                    format!("conditional DELETE returned {status}"),
                ),
                Err(e) => (true, e),
            };
            failed += 1;
            if next_try(Site::ConditionalDelete, failed, transient) == Next::GiveUp {
                return Err(err);
            }
            let jitter = rand::random::<u64>() % (wait / 2 + 1);
            tokio::time::sleep(Duration::from_millis(wait - jitter)).await;
            wait = backoff_after(wait);
        }
    }

    /// One conditional DELETE: `Ok(Ok(done))` the answer, `Ok(Err(status))` a status that is not an answer, `Err` no answer.
    async fn delete_if_match_once(
        &self,
        key: &Path,
        etag: &str,
    ) -> Result<Result<bool, u16>, String> {
        let credential = self
            .store
            .credentials()
            .get_credential()
            .await
            .map_err(|e| e.to_string())?;
        let req = self.request(&self.object_url(key).await?, etag, &credential)?;
        let resp = self.http.execute(req).await.map_err(|e| {
            if e.kind() == HttpErrorKind::Timeout {
                CONDITIONAL_DELETE_TIMEOUTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            e.to_string()
        })?;
        Ok(match resp.status().as_u16() {
            200 | 204 | 404 => Ok(true),
            412 => Ok(false),
            s => Err(s),
        })
    }
}

impl S3Delete {
    /// One signed request to the object's URL with `query`, `headers` and `body`: the status, and the answer's headers and body.
    async fn send(
        &self,
        method: http::Method,
        key: &Path,
        query: &[(&str, &str)],
        headers: &[(&'static str, &str)],
        body: bytes::Bytes,
    ) -> Result<(u16, http::HeaderMap, String), String> {
        let credential = self
            .store
            .credentials()
            .get_credential()
            .await
            .map_err(|e| e.to_string())?;
        let mut url = self.object_url(key).await?;
        {
            let mut q = url.query_pairs_mut();
            for (k, v) in query {
                q.append_pair(k, v);
            }
        }
        let mut req = object_store::client::HttpRequest::new(
            object_store::client::HttpRequestBody::from(body),
        );
        *req.method_mut() = method;
        *req.uri_mut() = url
            .as_str()
            .parse()
            .map_err(|e: http::uri::InvalidUri| e.to_string())?;
        for (k, v) in headers {
            req.headers_mut().insert(
                *k,
                http::HeaderValue::from_str(v).map_err(|e| e.to_string())?,
            );
        }
        object_store::aws::AwsAuthorizer::new(&credential, "s3", &self.region)
            .authorize(&mut req, None);
        let resp = self.http.execute(req).await.map_err(|e| e.to_string())?;
        let (parts, body) = resp.into_parts();
        let text = String::from_utf8(body.bytes().await.map_err(|e| e.to_string())?.to_vec())
            .map_err(|e| e.to_string())?;
        Ok((parts.status.as_u16(), parts.headers, text))
    }

    /// Start a multipart upload of `key` whose completion is create-only (clause C1-mp, DESIGN-v5.1 s3.4): the one multipart path of the
    /// daemon, which the packs and the store probe both go through (`object_store`'s own completion is unconditional, aws/mod.rs:441).
    pub async fn begin_create_only(&self, key: &Path) -> object_store::Result<S3CreateOnlyUpload> {
        let generic = |e: String| object_store::Error::Generic {
            store: "S3",
            source: e.into(),
        };
        let (status, _, xml) = self
            .send(
                http::Method::POST,
                key,
                &[("uploads", "")],
                &[],
                bytes::Bytes::new(),
            )
            .await
            .map_err(generic)?;
        if status != 200 {
            return Err(generic(format!("CreateMultipartUpload returned {status}")));
        }
        let upload_id = xml_tag(&xml, "UploadId")
            .ok_or_else(|| generic("CreateMultipartUpload answered no UploadId".to_string()))?;
        Ok(S3CreateOnlyUpload {
            ops: self.clone(),
            key: key.clone(),
            upload_id,
            next: 0,
            etags: Default::default(),
        })
    }

    /// Create `key` with `body` as a one-part multipart upload completed with `If-None-Match: *` (clause C1-mp): `Ok(true)` created, `Ok(false)`
    /// the key holds an object (412, or a 200 whose body is `PreconditionFailed`) and the upload is aborted. A store that rejects the request
    /// itself (`returned 501`) or fails in any other way is `Err`, and the upload is aborted too (a failed abort is counted, never swallowed).
    pub async fn complete_create_only(
        &self,
        key: &Path,
        body: bytes::Bytes,
    ) -> Result<bool, String> {
        use object_store::MultipartUpload;
        let mut upload = self
            .begin_create_only(key)
            .await
            .map_err(|e| e.to_string())?;
        let outcome = match upload.put_part(object_store::PutPayload::from(body)).await {
            Ok(()) => upload.complete().await.map(|_| true),
            Err(e) => Err(e),
        };
        let outcome = match outcome {
            Ok(created) => return Ok(created),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(e.to_string()),
        };
        if let Err(e) = upload.abort().await {
            crate::failloud::record(
                crate::failloud::Leak::ProbeObject,
                key.as_ref(),
                &e.to_string(),
            );
        }
        outcome
    }
}

/// One create-only multipart upload on S3 (see [`S3Delete::begin_create_only`]): parts are PUT as they come, and `complete` sends
/// `If-None-Match: *`, so the completion can never replace an object. A key that holds an object answers `AlreadyExists` (412, or a 200 whose
/// body is `PreconditionFailed`) and the upload stays open for the caller's `abort`; any other answer is `Generic`. No call retries: a part
/// that fails fails the upload (the caller aborts it and fails the flush loudly).
pub struct S3CreateOnlyUpload {
    ops: S3Delete,
    key: Path,
    upload_id: String,
    next: usize,
    etags: Arc<std::sync::Mutex<Vec<Option<String>>>>,
}

fn s3_err(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: e.into(),
    }
}

#[async_trait::async_trait]
impl object_store::MultipartUpload for S3CreateOnlyUpload {
    fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
        let idx = self.next;
        self.next += 1;
        self.etags.lock().unwrap().push(None);
        let (ops, key, id, etags) = (
            self.ops.clone(),
            self.key.clone(),
            self.upload_id.clone(),
            Arc::clone(&self.etags),
        );
        Box::pin(async move {
            let part = (idx + 1).to_string();
            let (status, headers, _) = ops
                .send(
                    http::Method::PUT,
                    &key,
                    &[("partNumber", &part), ("uploadId", &id)],
                    &[],
                    bytes::Bytes::from(data),
                )
                .await
                .map_err(s3_err)?;
            if status != 200 {
                return Err(s3_err(format!("UploadPart returned {status}")));
            }
            let etag = headers
                .get(http::header::ETAG)
                .ok_or_else(|| s3_err("UploadPart answered no ETag"))?
                .to_str()
                .map_err(|_| s3_err("UploadPart answered an ETag that is not text"))?;
            etags.lock().unwrap()[idx] = Some(etag.to_string());
            Ok(())
        })
    }

    async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
        let mut body = String::from("<CompleteMultipartUpload>");
        for (i, etag) in self.etags.lock().unwrap().iter().enumerate() {
            let etag = etag
                .as_ref()
                .ok_or_else(|| s3_err(format!("part {} never landed", i + 1)))?;
            body.push_str(&format!(
                "<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>",
                i + 1
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        // Mutation: the completion is unconditional, as the packs' was.
        let cond: &[(&'static str, &str)] = if cfg!(feature = "mut_multipart_unconditional") {
            &[]
        } else {
            &[("if-none-match", "*")]
        };
        let (status, _, xml) = self
            .ops
            .send(
                http::Method::POST,
                &self.key,
                &[("uploadId", &self.upload_id)],
                cond,
                body.into(),
            )
            .await
            .map_err(s3_err)?;
        let exists = || object_store::Error::AlreadyExists {
            path: self.key.to_string(),
            source: "CompleteMultipartUpload: the key holds an object (412)".into(),
        };
        match status {
            412 => Err(exists()),
            // CompleteMultipartUpload may answer 200 and carry the failure in the body.
            200 => match xml_tag(&xml, "Code").as_deref() {
                None => Ok(object_store::PutResult {
                    e_tag: xml_tag(&xml, "ETag"),
                    version: None,
                }),
                Some("PreconditionFailed") => Err(exists()),
                Some("NotImplemented") => Err(s3_err("CompleteMultipartUpload returned 501")),
                Some(code) => Err(s3_err(format!("CompleteMultipartUpload answered {code}"))),
            },
            s => Err(s3_err(format!("CompleteMultipartUpload returned {s}"))),
        }
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        match self
            .ops
            .send(
                http::Method::DELETE,
                &self.key,
                &[("uploadId", &self.upload_id)],
                &[],
                bytes::Bytes::new(),
            )
            .await
            .map_err(s3_err)?
        {
            (204, _, _) => Ok(()),
            (404, _, _) => Err(object_store::Error::NotFound {
                path: self.key.to_string(),
                source: "the upload is gone".into(),
            }),
            (s, _, _) => Err(s3_err(format!("AbortMultipartUpload returned {s}"))),
        }
    }
}

impl std::fmt::Debug for S3CreateOnlyUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S3CreateOnlyUpload({}, {})", self.key, self.upload_id)
    }
}

/// The S3 store every GlideFS reader and writer holds: `object_store`'s own `AmazonS3`, except that `put_multipart_opts` starts a create-only
/// upload ([`S3CreateOnlyUpload`]). `object_store`'s multipart completion is unconditional (aws/mod.rs:441, no mode in `PutMultipartOptions`),
/// so a pack completed through it could replace an object: there is no unconditional multipart path left to take.
#[derive(Debug)]
pub struct S3CreateOnly {
    inner: Arc<object_store::aws::AmazonS3>,
    ops: S3Delete,
}

impl S3CreateOnly {
    pub fn new(
        inner: Arc<object_store::aws::AmazonS3>,
        region: Option<String>,
        http: HttpClient,
    ) -> Self {
        let ops = S3Delete::new(Arc::clone(&inner), region, http);
        Self { inner, ops }
    }
}

impl std::fmt::Display for S3CreateOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for S3CreateOnly {
    async fn put_opts(
        &self,
        l: &Path,
        p: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &Path,
        _o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        Ok(Box::new(self.ops.begin_create_only(l).await?))
    }
    async fn get_opts(
        &self,
        l: &Path,
        o: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(l, o).await
    }
    async fn get_ranges(
        &self,
        l: &Path,
        r: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.inner.get_ranges(l, r).await
    }
    async fn delete(&self, l: &Path) -> object_store::Result<()> {
        self.inner.delete(l).await
    }
    fn delete_stream<'a>(
        &'a self,
        locations: futures::stream::BoxStream<'a, object_store::Result<Path>>,
    ) -> futures::stream::BoxStream<'a, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// The text of the first `<tag>..</tag>` in an S3 XML answer.
fn xml_tag(xml: &str, tag: &str) -> Option<String> {
    let rest = &xml[xml.find(&format!("<{tag}>"))? + tag.len() + 2..];
    Some(rest[..rest.find(&format!("</{tag}>"))?].to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse() {
        let cases = [
            ("file:/path", (ObjectStoreScheme::Local, "path")),
            ("file:///path", (ObjectStoreScheme::Local, "path")),
            ("memory:/path", (ObjectStoreScheme::Memory, "path")),
            ("memory:///", (ObjectStoreScheme::Memory, "")),
            ("s3://bucket/path", (ObjectStoreScheme::AmazonS3, "path")),
            ("s3a://bucket/path", (ObjectStoreScheme::AmazonS3, "path")),
            (
                "https://s3.region.amazonaws.com/bucket",
                (ObjectStoreScheme::AmazonS3, ""),
            ),
            (
                "https://s3.region.amazonaws.com/bucket/path",
                (ObjectStoreScheme::AmazonS3, "path"),
            ),
            (
                "https://bucket.s3.region.amazonaws.com",
                (ObjectStoreScheme::AmazonS3, ""),
            ),
            (
                "https://ACCOUNT_ID.r2.cloudflarestorage.com/bucket",
                (ObjectStoreScheme::AmazonS3, ""),
            ),
            (
                "https://ACCOUNT_ID.r2.cloudflarestorage.com/bucket/path",
                (ObjectStoreScheme::AmazonS3, "path"),
            ),
            (
                "abfs://container/path",
                (ObjectStoreScheme::MicrosoftAzure, "path"),
            ),
            (
                "abfs://file_system@account_name.dfs.core.windows.net/path",
                (ObjectStoreScheme::MicrosoftAzure, "path"),
            ),
            (
                "abfss://file_system@account_name.dfs.core.windows.net/path",
                (ObjectStoreScheme::MicrosoftAzure, "path"),
            ),
            (
                "https://account.dfs.core.windows.net",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "https://account.dfs.core.windows.net/container/path",
                (ObjectStoreScheme::MicrosoftAzure, "path"),
            ),
            (
                "https://account.blob.core.windows.net",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "https://account.blob.core.windows.net/container/path",
                (ObjectStoreScheme::MicrosoftAzure, "path"),
            ),
            (
                "az://account/container",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "az://account/container/path",
                (ObjectStoreScheme::MicrosoftAzure, "path"),
            ),
            (
                "gs://bucket/path",
                (ObjectStoreScheme::GoogleCloudStorage, "path"),
            ),
            (
                "gs://test.example.com/path",
                (ObjectStoreScheme::GoogleCloudStorage, "path"),
            ),
            ("http://mydomain/path", (ObjectStoreScheme::Http, "path")),
            ("https://mydomain/path", (ObjectStoreScheme::Http, "path")),
            (
                "s3://bucket/foo%20bar",
                (ObjectStoreScheme::AmazonS3, "foo bar"),
            ),
            (
                "s3://bucket/foo bar",
                (ObjectStoreScheme::AmazonS3, "foo bar"),
            ),
            ("s3://bucket/😀", (ObjectStoreScheme::AmazonS3, "😀")),
            (
                "s3://bucket/%F0%9F%98%80",
                (ObjectStoreScheme::AmazonS3, "😀"),
            ),
            (
                "https://foo/bar%20baz",
                (ObjectStoreScheme::Http, "bar baz"),
            ),
            (
                "file:///bar%252Efoo",
                (ObjectStoreScheme::Local, "bar%2Efoo"),
            ),
            (
                "abfss://file_system@account.dfs.fabric.microsoft.com/",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "abfss://file_system@account.dfs.fabric.microsoft.com/",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "https://account.dfs.fabric.microsoft.com/",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "https://account.dfs.fabric.microsoft.com/container",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "https://account.dfs.fabric.microsoft.com/container/path",
                (ObjectStoreScheme::MicrosoftAzure, "path"),
            ),
            (
                "https://account.blob.fabric.microsoft.com/",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "https://account.blob.fabric.microsoft.com/container",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "https://account.blob.fabric.microsoft.com/container/path",
                (ObjectStoreScheme::MicrosoftAzure, "path"),
            ),
        ];

        for (s, (expected_scheme, expected_path)) in cases {
            let url = Url::parse(s).unwrap();
            let (scheme, path) = ObjectStoreScheme::parse(&url).unwrap();

            assert_eq!(scheme, expected_scheme, "{s}");
            assert_eq!(path, Path::parse(expected_path).unwrap(), "{s}");
        }

        let neg_cases = [
            "unix:/run/foo.socket",
            "file://remote/path",
            "memory://remote/",
        ];
        for s in neg_cases {
            let url = Url::parse(s).unwrap();
            assert!(ObjectStoreScheme::parse(&url).is_err());
        }
    }
}

#[cfg(test)]
pub(crate) mod slack_tests {
    use super::*;

    fn parse(request_timeout_secs: u64) -> Result<(), object_store::Error> {
        let url = Url::parse("memory:///x").unwrap();
        parse_url_opts(
            &url,
            Vec::<(String, String)>::new(),
            None,
            Some(Duration::from_secs(request_timeout_secs)),
        )
        .map(|_| ())
    }

    /// The store write slack is built from the client's real timeout: the default fits, and a config with a longer request timeout is refused
    /// at startup with a typed error (`snapshot_owner::store_config_admitted`; `mut_store_config_unchecked` admits it).
    #[test]
    fn a_store_config_that_breaks_the_slack_is_refused() {
        assert!(
            DEFAULT_REQUEST_TIMEOUT.as_secs()
                <= glidefs_kernels::snapshot_owner::REQUEST_TIMEOUT_SECS
        );
        parse(300).expect("the default request timeout is admitted");
        match parse(301) {
            Err(object_store::Error::Generic { source, .. }) => {
                assert!(
                    source.downcast_ref::<StoreConfigRefused>().is_some(),
                    "{source}"
                );
            }
            other => panic!("a 301 s request timeout must be refused, got {other:?}"),
        }
    }

    /// The signature's date is fixed when a request is signed, and object_store 0.12.5 signs once, before its retry loop (`aws/client.rs`
    /// `with_aws_sigv4` before `.retryable()`; `client/retry.rs` re-sends the same signed request). The slack's 15-minute term starts at that
    /// signing. A different object_store version turns this red: re-read those two places, then update the version here.
    #[test]
    fn object_store_is_the_version_whose_signing_was_read() {
        let lock = include_str!("../../Cargo.lock");
        let at = lock
            .find("name = \"object_store\"")
            .expect("object_store in Cargo.lock");
        assert!(
            lock[at..]
                .lines()
                .nth(1)
                .unwrap()
                .contains("version = \"0.12.5\""),
            "object_store moved: re-read its signing (see this test's doc)"
        );
    }

    /// A write is signed after the gate: `snapshot_owned` feeds `may_write` (`cut_may_write`) to `cut_plan::step` before every step, and the plan emits
    /// a marker or snapshot write only while the request may write (`cut_plan::thm_an_expired_cut_writes_nothing`); the signing happens inside the
    /// store call that follows (`a_removed_closed_marker_has_no_late_cut_to_stop`: `write_at <= signed_at`). A store write outside the plan's `Next`
    /// arms, or a step that does not take `may_write`, turns this red.
    #[test]
    fn every_owned_write_is_gated_before_it_is_signed() {
        let flush = include_str!("block/write_cache/flush.rs");
        let start = flush
            .find("pub async fn snapshot_owned")
            .expect("snapshot_owned");
        let body = &flush[start..];
        let body = &body[..body
            .find("pub(crate) async fn owned_cut_answer")
            .expect("end")];
        let gate = body
            .find("snapshot_owner::cut_may_write(")
            .expect("no cut_may_write gate");
        let step = body
            .find("step(cut, obs, may_write)")
            .expect("the plan is not stepped with the gate");
        assert!(gate < step, "the gate is read before the plan is stepped");
        for (write, arm) in [
            ("put_cut_marker(", "Next::PutMarker {"),
            ("put_cut_manifest(", "Next::PutSnapshot {"),
        ] {
            let w = body.find(write).unwrap_or_else(|| panic!("no {write}"));
            let at = body[..w]
                .rfind("Next::")
                .unwrap_or_else(|| panic!("no plan arm before {write}"));
            assert!(
                body[at..].starts_with(arm),
                "{write} must sit in the plan's {arm} arm"
            );
            assert!(
                body[at..w].lines().count() < 12,
                "the write must be the arm's own step: {write}"
            );
        }
    }

    /// (b) A PUT the client times out stops sending its body: against a store that stops reading mid-body, the client gives up at its timeout,
    /// closes the connection, and the store sees the end of the stream with less than the declared Content-Length received, so the store has no
    /// whole body to apply (AX-s3-whole-body). The router's own cancel of an owned cut drops the same request future.
    #[tokio::test]
    async fn an_abandoned_put_stops_sending_its_body() {
        use object_store::{ObjectStore, PutPayload, aws::AmazonS3Builder};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            // Read the headers, then stop reading while the client is mid-body.
            let mut head = Vec::new();
            let mut buf = [0u8; 4096];
            let split = loop {
                let n = conn.read(&mut buf).await.unwrap();
                assert!(n > 0, "closed before the headers");
                head.extend_from_slice(&buf[..n]);
                if let Some(i) = head.windows(4).position(|w| w == b"\r\n\r\n") {
                    break i + 4;
                }
            };
            let headers = String::from_utf8_lossy(&head[..split]).to_ascii_lowercase();
            let declared: usize = headers
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .expect("a PUT declares its length")
                .trim()
                .parse()
                .unwrap();
            let mut received = head.len() - split;
            tokio::time::sleep(Duration::from_secs(3)).await; // the client times out (1 s) while this sleeps
            // Drain what was already sent; the end of the stream arrives when the client closed.
            let end = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    match conn.read(&mut buf).await {
                        Ok(0) | Err(_) => break true,
                        Ok(n) => received += n,
                    }
                }
            })
            .await
            .unwrap_or(false);
            let _ = conn.shutdown().await;
            (declared, received, end)
        });
        let store = AmazonS3Builder::new()
            .with_endpoint(format!("http://127.0.0.1:{port}"))
            .with_bucket_name("b")
            .with_region("us-east-1")
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_client_options(
                ClientOptions::default()
                    .with_allow_http(true)
                    .with_timeout(Duration::from_secs(1)),
            )
            .build()
            .unwrap();
        let payload = PutPayload::from(vec![7u8; 64 * 1024 * 1024]);
        let put = store.put(&Path::from("x"), payload).await;
        assert!(put.is_err(), "the stalled PUT timed out");
        let (declared, received, end) = tokio::time::timeout(Duration::from_secs(30), server)
            .await
            .expect("the store saw the connection")
            .unwrap();
        assert!(end, "the client closed the connection");
        assert!(
            received < declared,
            "the client stopped sending: {received} of {declared} bytes arrived"
        );
    }

    /// A fake S3 holding one object: `DELETE` with `If-Match` answers 412 unless it names the object's current ETag (and leaves it), 204
    /// when it does (the object is removed), 404 when gone; with no `If-Match` it deletes (as S3 does). Records what it was asked.
    mod fake_s3 {
        use std::sync::{Arc, Mutex};
        pub struct Fake {
            pub etag: Mutex<Option<String>>,
            pub asked: Mutex<Vec<Option<String>>>,
            /// How many of the next DELETEs answer `status` before the object is consulted.
            pub fail: Mutex<(u32, u16)>,
        }
        pub async fn serve(fake: Arc<Fake>) -> std::net::SocketAddr {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let Ok((sock, _)) = listener.accept().await else {
                        return;
                    };
                    let fake = Arc::clone(&fake);
                    tokio::spawn(async move {
                        let svc = hyper::service::service_fn(
                            move |req: hyper::Request<hyper::body::Incoming>| {
                                let fake = Arc::clone(&fake);
                                async move {
                                    let want = req
                                        .headers()
                                        .get("if-match")
                                        .map(|v| v.to_str().unwrap().to_string());
                                    fake.asked.lock().unwrap().push(want.clone());
                                    let injected = {
                                        let mut f = fake.fail.lock().unwrap();
                                        if f.0 > 0 {
                                            f.0 -= 1;
                                            Some(f.1)
                                        } else {
                                            None
                                        }
                                    };
                                    let mut cur = fake.etag.lock().unwrap();
                                    let status = match (&*cur, want) {
                                        _ if injected.is_some() => injected.unwrap(),
                                        (None, _) => 404,
                                        (Some(c), Some(w)) if *c != w => 412,
                                        _ => {
                                            *cur = None;
                                            204
                                        }
                                    };
                                    Ok::<_, std::convert::Infallible>(
                                        hyper::Response::builder()
                                            .status(status)
                                            .body(http_body_util::Empty::<bytes::Bytes>::new())
                                            .unwrap(),
                                    )
                                }
                            },
                        );
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(hyper_util::rt::TokioIo::new(sock), svc)
                            .await;
                    });
                }
            });
            addr
        }
    }

    fn s3_at(endpoint: &str) -> S3Delete {
        let http = SharedHttp::default();
        let store = object_store::aws::AmazonS3Builder::new()
            .with_region("eu-west-1")
            .with_bucket_name("bk")
            .with_endpoint(endpoint)
            .with_client_options(
                ClientOptions::default()
                    .with_allow_http(true)
                    .with_timeout(Duration::from_secs(30)),
            )
            .with_http_connector(http.clone())
            .with_access_key_id("AKIDEXAMPLE")
            .with_secret_access_key("secret")
            .build()
            .unwrap();
        S3Delete::new(
            Arc::new(store),
            Some("eu-west-1".into()),
            http.client().expect("the store built a client"),
        )
    }

    /// The conditional DELETE leaves an object a newer writer replaced (412) and removes the one at the version it read; a gone object is
    /// a finished delete. Red under `mut_sweep_ignores_version`, which sends no `If-Match`.
    #[tokio::test]
    async fn the_conditional_delete_leaves_a_replaced_object() {
        let fake = Arc::new(fake_s3::Fake {
            etag: std::sync::Mutex::new(Some("\"v2\"".into())),
            asked: Default::default(),
            fail: Default::default(),
        });
        let addr = fake_s3::serve(Arc::clone(&fake)).await;
        let d = s3_at(&format!("http://{addr}"));
        let key = Path::from("index/snapshots/vol@1.json");
        assert!(
            !d.delete_if_match(&key, "\"v1\"").await.unwrap(),
            "a stale version is a newer writer's object"
        );
        assert_eq!(
            fake.etag.lock().unwrap().as_deref(),
            Some("\"v2\""),
            "the replacement survives"
        );
        assert!(d.delete_if_match(&key, "\"v2\"").await.unwrap());
        assert!(
            fake.etag.lock().unwrap().is_none(),
            "the current version is removed"
        );
        assert!(
            d.delete_if_match(&key, "\"v2\"").await.unwrap(),
            "a repeat finds it gone"
        );
        assert!(
            fake.asked.lock().unwrap().iter().all(|h| h.is_some()),
            "every DELETE carried If-Match"
        );
    }

    /// A conditional DELETE answered 503 (SlowDown) is sent again and lands when the store recovers; a 412 is never repeated, and a store that
    /// keeps throttling gets exactly `bound(ConditionalDelete)` tries. Red under `mut_attempts_unbounded` (it never gives up) and when the
    /// retry is removed (the first 503 is the answer).
    #[tokio::test]
    async fn a_throttled_conditional_delete_is_sent_again_and_a_412_is_not() {
        let fake = Arc::new(fake_s3::Fake {
            etag: std::sync::Mutex::new(Some("\"v2\"".into())),
            asked: Default::default(),
            fail: std::sync::Mutex::new((3, 503)),
        });
        let addr = fake_s3::serve(Arc::clone(&fake)).await;
        let d = s3_at(&format!("http://{addr}"));
        let key = Path::from("heads/vol");
        assert!(
            d.delete_if_match(&key, "\"v2\"").await.unwrap(),
            "lands after three 503s"
        );
        assert_eq!(fake.asked.lock().unwrap().len(), 4);
        assert!(fake.etag.lock().unwrap().is_none());

        *fake.etag.lock().unwrap() = Some("\"v9\"".into());
        fake.asked.lock().unwrap().clear();
        assert!(!d.delete_if_match(&key, "\"v2\"").await.unwrap());
        assert_eq!(
            fake.asked.lock().unwrap().len(),
            1,
            "a 412 is a newer writer's answer: one try"
        );

        *fake.fail.lock().unwrap() = (1000, 503);
        fake.asked.lock().unwrap().clear();
        let err = d.delete_if_match(&key, "\"v9\"").await.unwrap_err();
        assert!(err.contains("503"), "{err}");
        assert_eq!(
            fake.asked.lock().unwrap().len() as u32,
            glidefs_kernels::attempts::bound(glidefs_kernels::attempts::Site::ConditionalDelete)
        );

        *fake.fail.lock().unwrap() = (1000, 409);
        fake.asked.lock().unwrap().clear();
        assert!(d.delete_if_match(&key, "\"v9\"").await.is_err());
        assert_eq!(
            fake.asked.lock().unwrap().len(),
            1,
            "a 409 is a racing writer, not a throttle: one try"
        );
    }

    /// A DELETE that never answers is a try with no answer: it times out, is repeated `bound(ConditionalDelete)` times, counted, and the call
    /// ends in an error (the purge books it owed) within the bound. Red under `mut_attempts_unbounded` and when `send` has no timeout (hangs).
    #[tokio::test]
    async fn a_conditional_delete_that_never_answers_ends_as_an_error_within_the_bound() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let held = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let h = Arc::clone(&held);
        tokio::spawn(async move {
            let mut socks = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                h.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                socks.push(sock); // accepted, never answered
            }
        });
        let http = SharedHttp::default();
        let store = object_store::aws::AmazonS3Builder::new()
            .with_region("eu-west-1")
            .with_bucket_name("bk")
            .with_endpoint(format!("http://{addr}"))
            .with_client_options(
                ClientOptions::default()
                    .with_allow_http(true)
                    .with_timeout(Duration::from_millis(100)),
            )
            .with_http_connector(http.clone())
            .with_access_key_id("AKIDEXAMPLE")
            .with_secret_access_key("secret")
            .build()
            .unwrap();
        let d = S3Delete::new(
            Arc::new(store),
            Some("eu-west-1".into()),
            http.client().expect("the store built a client"),
        );
        let before = conditional_delete_timeouts();
        let r = tokio::time::timeout(
            Duration::from_secs(30),
            d.delete_if_match(&Path::from("heads/vol"), "\"v1\""),
        )
        .await
        .expect("the call ends within the bound");
        assert!(r.is_err());
        let tries =
            glidefs_kernels::attempts::bound(glidefs_kernels::attempts::Site::ConditionalDelete);
        assert!(
            conditional_delete_timeouts() - before >= u64::from(tries),
            "every try timed out and was counted"
        );
    }

    /// A fake S3 for the multipart protocol on one key: `POST ?uploads` answers an upload id, `PUT ?partNumber` an ETag, `POST ?uploadId`
    /// completes (412 when `enforces` and the key holds an object; always 200 when not), `DELETE ?uploadId` aborts. Records every request.
    pub(crate) mod fake_mp {
        use std::sync::{Arc, Mutex};
        pub struct Fake {
            pub enforces: bool,
            pub exists: Mutex<bool>,
            /// The size of the object the key holds (the bytes of the parts its completion took); HEAD answers it.
            pub size: Mutex<u64>,
            /// The bytes of the parts uploaded and not yet completed.
            pub staged: Mutex<u64>,
            /// (method, query, if-none-match) of every request.
            pub asked: Mutex<Vec<(String, String, Option<String>)>>,
        }
        /// The S3 store GlideFS builds, pointed at the fake.
        pub fn store(addr: std::net::SocketAddr) -> super::super::S3CreateOnly {
            let http = super::super::SharedHttp::default();
            let store = object_store::aws::AmazonS3Builder::new()
                .with_region("eu-west-1")
                .with_bucket_name("bk")
                .with_endpoint(format!("http://{addr}"))
                .with_client_options(
                    object_store::ClientOptions::default()
                        .with_allow_http(true)
                        .with_timeout(std::time::Duration::from_secs(30)),
                )
                .with_http_connector(http.clone())
                .with_access_key_id("AKIDEXAMPLE")
                .with_secret_access_key("secret")
                .build()
                .unwrap();
            super::super::S3CreateOnly::new(
                Arc::new(store),
                Some("eu-west-1".into()),
                http.client().expect("the store built a client"),
            )
        }
        pub async fn serve(fake: Arc<Fake>) -> std::net::SocketAddr {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let Ok((sock, _)) = listener.accept().await else {
                        return;
                    };
                    let fake = Arc::clone(&fake);
                    tokio::spawn(async move {
                        let svc = hyper::service::service_fn(
                            move |req: hyper::Request<hyper::body::Incoming>| {
                                let fake = Arc::clone(&fake);
                                async move {
                                    let method = req.method().to_string();
                                    let query = req.uri().query().unwrap_or("").to_string();
                                    let inm = req
                                        .headers()
                                        .get("if-none-match")
                                        .map(|v| v.to_str().unwrap().to_string());
                                    let body = http_body_util::BodyExt::collect(req.into_body())
                                        .await
                                        .map(|b| b.to_bytes().len() as u64)
                                        .unwrap_or(0);
                                    fake.asked.lock().unwrap().push((
                                        method.clone(),
                                        query.clone(),
                                        inm.clone(),
                                    ));
                                    let resp = hyper::Response::builder();
                                    let (resp, body) = match (method.as_str(), query.as_str()) {
                                        ("POST", "uploads=") => (
                                            resp.status(200),
                                            "<InitiateMultipartUploadResult><UploadId>up1</UploadId></InitiateMultipartUploadResult>",
                                        ),
                                        ("PUT", q) if q.contains("partNumber=") => {
                                            *fake.staged.lock().unwrap() += body;
                                            (resp.status(200).header("etag", "\"part\""), "")
                                        }
                                        ("HEAD", _) => {
                                            if *fake.exists.lock().unwrap() {
                                                (
                                                    resp.status(200)
                                                        .header(
                                                            "content-length",
                                                            fake.size.lock().unwrap().to_string(),
                                                        )
                                                        .header("etag", "\"obj\"")
                                                        .header(
                                                            "last-modified",
                                                            "Mon, 01 Jan 2024 00:00:00 GMT",
                                                        ),
                                                    "",
                                                )
                                            } else {
                                                (resp.status(404), "")
                                            }
                                        }
                                        ("POST", _) => {
                                            let mut exists = fake.exists.lock().unwrap();
                                            if fake.enforces
                                                && inm.as_deref() == Some("*")
                                                && *exists
                                            {
                                                (resp.status(412), "")
                                            } else {
                                                *exists = true;
                                                *fake.size.lock().unwrap() = std::mem::take(
                                                    &mut *fake.staged.lock().unwrap(),
                                                );
                                                (
                                                    resp.status(200),
                                                    "<CompleteMultipartUploadResult><ETag>\"obj\"</ETag></CompleteMultipartUploadResult>",
                                                )
                                            }
                                        }
                                        ("DELETE", _) => (resp.status(204), ""),
                                        _ => (resp.status(400), ""),
                                    };
                                    Ok::<_, std::convert::Infallible>(
                                        resp.body(http_body_util::Full::new(bytes::Bytes::from(
                                            body,
                                        )))
                                        .unwrap(),
                                    )
                                }
                            },
                        );
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(hyper_util::rt::TokioIo::new(sock), svc)
                            .await;
                    });
                }
            });
            addr
        }
    }

    /// C1-mp on the wire: the completion carries `If-None-Match: *`; over an absent key it creates the object, over a present one it is
    /// refused (412) and the upload aborted. Red under `mut_multipart_unconditional`, which sends the completion without the header.
    #[tokio::test]
    async fn the_multipart_completion_is_create_only() {
        let fake = Arc::new(fake_mp::Fake {
            enforces: true,
            exists: Default::default(),
            size: Default::default(),
            staged: Default::default(),
            asked: Default::default(),
        });
        let addr = fake_mp::serve(Arc::clone(&fake)).await;
        let d = s3_at(&format!("http://{addr}"));
        let key = Path::from("probe/mp");
        assert!(
            d.complete_create_only(&key, bytes::Bytes::from_static(b"x"))
                .await
                .unwrap(),
            "an absent key is created"
        );
        assert!(
            !d.complete_create_only(&key, bytes::Bytes::from_static(b"y"))
                .await
                .unwrap(),
            "a present key is refused"
        );
        let asked = fake.asked.lock().unwrap();
        let completions: Vec<_> = asked
            .iter()
            .filter(|(m, q, _)| m == "POST" && q.starts_with("uploadId"))
            .collect();
        assert_eq!(completions.len(), 2);
        assert!(
            completions
                .iter()
                .all(|(_, _, inm)| inm.as_deref() == Some("*")),
            "every completion carried If-None-Match: *: {completions:?}"
        );
        assert_eq!(
            asked.iter().filter(|(m, _, _)| m == "DELETE").count(),
            1,
            "the refused upload was aborted, the created one was not"
        );
    }

    /// A 200 whose body is an `<Error>` is how S3 can answer a failed completion.
    #[test]
    fn a_completion_error_is_read_from_a_200_body() {
        assert_eq!(
            xml_tag(
                "<Error><Code>PreconditionFailed</Code><Message>m</Message></Error>",
                "Code"
            )
            .as_deref(),
            Some("PreconditionFailed")
        );
        assert_eq!(
            xml_tag(
                "<CompleteMultipartUploadResult><ETag>e</ETag></CompleteMultipartUploadResult>",
                "Code"
            ),
            None
        );
    }

    /// The signed request carries `If-Match` as a signed header on the key's URL.
    #[tokio::test]
    async fn the_s3_delete_signs_if_match() {
        let d = s3_at("http://127.0.0.1:1");
        let cred = object_store::aws::AwsCredential {
            key_id: "AKIDEXAMPLE".into(),
            secret_key: "secret".into(),
            token: None,
        };
        let url = d.object_url(&Path::from("a/b")).await.unwrap();
        let req = d.request(&url, "\"abc\"", &cred).unwrap();
        assert_eq!(req.method(), http::Method::DELETE);
        assert_eq!(req.headers().get("if-match").unwrap(), "\"abc\"");
        assert!(
            req.headers()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap()
                .contains("if-match")
        );
    }

    /// Against real S3 (`BEYOND_S3_TEST_BUCKET`, ambient AWS credentials; a live test outside the gate, run with `-- --ignored`): a delete at a
    /// stale ETag is refused and leaves the object, and at the current one removes it.
    /// A store with no conditional DELETE is refused where its caller is built (the daemon, the collector, every CLI), not at its first delete.
    #[test]
    fn a_store_with_no_conditional_delete_is_refused_at_construction() {
        for u in ["memory:///", "file:///tmp/glidefs-no-such-store"] {
            let url: Url = u.parse().unwrap();
            let err =
                required_cond_delete(&url, std::iter::empty::<(String, String)>(), None, None)
                    .err()
                    .expect("a store with no conditional DELETE is refused");
            assert!(
                err.to_string().contains("no conditional DELETE"),
                "{u}: {err}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "live: needs a real S3 bucket (BEYOND_S3_TEST_BUCKET)"]
    async fn if_match_delete_against_real_s3() {
        use object_store::{ObjectStore, PutMode, PutOptions};
        let bucket = std::env::var("BEYOND_S3_TEST_BUCKET").expect("BEYOND_S3_TEST_BUCKET");
        let url: Url = format!("s3://{bucket}/glidefs-cond-delete")
            .parse()
            .unwrap();
        let (store, base) =
            parse_url_opts(&url, std::iter::empty::<(String, String)>(), None, None).unwrap();
        let d = s3_conditional_delete(&url, std::iter::empty::<(String, String)>(), None, None)
            .unwrap()
            .expect("an S3 url");
        let key = base.child("probe");
        let first = store
            .put_opts(
                &key,
                "one".into(),
                PutOptions {
                    mode: PutMode::Overwrite,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .e_tag
            .unwrap();
        let second = store
            .put_opts(
                &key,
                "two".into(),
                PutOptions {
                    mode: PutMode::Overwrite,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .e_tag
            .unwrap();
        assert_ne!(first, second);
        assert!(!d.delete_if_match(&key, &first).await.unwrap(), "the 412");
        assert!(store.get(&key).await.is_ok(), "the object is still there");
        assert!(d.delete_if_match(&key, &second).await.unwrap());
        assert!(matches!(
            store.get(&key).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
}
