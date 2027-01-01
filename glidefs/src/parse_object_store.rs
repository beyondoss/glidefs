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

use crate::store_ops::StoreOps;
use crate::store_ops::azure::AzureOps;
use crate::store_ops::gcs::{GcsOps, GcsStore};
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
/// - `az://container/path` -> [`MicrosoftAzure`](crate::azure::MicrosoftAzure) (also supports `adl`, `azure`, `abfs`, `abfss`)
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
            ("az" | "adl" | "azure" | "abfs" | "abfss", Some(_)) => (Self::MicrosoftAzure, url.path()),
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
) -> Result<(Arc<dyn ObjectStore>, Path), object_store::Error>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    let opened = open_store(url, options, connect_timeout, request_timeout, None)?;
    Ok((opened.store, opened.path))
}

/// A store opened from its URL, with the operations `object_store` has no call for.
#[derive(Clone)]
pub struct Opened {
    pub store: Arc<dyn ObjectStore>,
    /// The conditional DELETE and the create-only large upload, over the store's own HTTP client and credentials. `None`: a store GlideFS cannot
    /// serve volumes from (a local directory, memory).
    pub ops: Option<StoreOps>,
    /// The path of the URL, inside the bucket.
    pub path: Path,
}

impl Opened {
    /// The conditional operations, for a caller that cannot run without them (the server, the collector, every CLI that builds a `ContentStore`):
    /// a store with none is refused where the caller is built, not at the first delete.
    pub fn required_ops(&self) -> Result<Arc<StoreOps>, object_store::Error> {
        self.ops.clone().map(Arc::new).ok_or_else(|| object_store::Error::Generic {
            store: "object store config",
            source: "this store has no conditional DELETE: GlideFS serves volumes from S3, Azure Blob and Google Cloud Storage".into(),
        })
    }
}

/// Open the store at `url`: the one place that knows the providers. `retry`: `None` is `object_store`'s default (10 retries of any 5xx, 429 and
/// 408, whatever the request's idempotency). The metadata store passes `max_retries: 0`: a conditional write that landed and then answered 5xx
/// must not be retried into a 412 that reads as "not applied".
pub fn open_store<I, K, V>(
    url: &Url,
    options: I,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
    retry: Option<object_store::RetryConfig>,
) -> Result<Opened, object_store::Error>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    open_store_on(url, options, connect_timeout, request_timeout, retry, SharedHttp::default())
}

fn config_error(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> object_store::Error {
    object_store::Error::Generic { store: "object store config", source: e.into() }
}

fn open_store_on<I, K, V>(
    url: &Url,
    options: I,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
    retry: Option<object_store::RetryConfig>,
    http: SharedHttp,
) -> Result<Opened, object_store::Error>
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
        return Err(config_error(StoreConfigRefused { request_timeout }));
    }
    let client_options = ClientOptions::default()
        .with_connect_timeout(connect_timeout.unwrap_or(Duration::from_secs(10)))
        .with_timeout(request_timeout);
    let retry = retry.unwrap_or_default();
    // The store's own client, once it is built on `http`: its operations share its connections.
    let client = || http.client().ok_or_else(|| config_error("the store built no HTTP client"));

    let (store, ops): (Arc<dyn ObjectStore>, Option<StoreOps>) = match scheme {
        ObjectStoreScheme::Local => (Arc::new(LocalFileSystem::new()), None),
        ObjectStoreScheme::Memory => (Arc::new(InMemory::new()), None),
        ObjectStoreScheme::AmazonS3 => {
            http.pin(&client_options)?;
            let builder = aws_builder(url, options, client_options, http.clone());
            let region = builder.get_config_value(&object_store::aws::AmazonS3ConfigKey::Region);
            let store = Arc::new(builder.with_retry(retry).build()?);
            let ops = S3Delete::new(Arc::clone(&store), region, client()?);
            (Arc::new(CreateOnlyStore { inner: store, ops: StoreOps::S3(ops.clone()) }), Some(StoreOps::S3(ops)))
        }
        ObjectStoreScheme::MicrosoftAzure => {
            use object_store::azure::{AzureConfigKey as Key, MicrosoftAzureBuilder};
            http.pin(&client_options)?;
            let named = AzureUrl::parse(url)?;
            let mut builder = MicrosoftAzureBuilder::new().with_client_options(client_options).with_http_connector(http.clone()).with_retry(retry);
            for (key, value) in options {
                if let Some(k) = known_option("azure_", key.as_ref())? {
                    builder = builder.with_config(k, value);
                }
            }
            builder = builder.with_container_name(&named.container);
            if let Some(account) = &named.account {
                builder = builder.with_account(account);
            }
            let account = builder.get_config_value(&Key::AccountName).ok_or_else(|| config_error("[azure] names no storage_account_name, and neither does the URL"))?;
            let endpoint = builder.get_config_value(&Key::Endpoint).unwrap_or_else(|| format!("https://{account}.blob.core.windows.net"));
            let mut container: Url = endpoint.parse().map_err(config_error)?;
            container.path_segments_mut().map_err(|()| config_error("the Azure endpoint takes no path"))?.pop_if_empty().push(&named.container);
            let store = Arc::new(builder.build()?);
            let ops = StoreOps::Azure(AzureOps::new(Arc::clone(&store), account, container, client()?));
            (Arc::new(CreateOnlyStore { inner: store, ops: ops.clone() }), Some(ops))
        }
        ObjectStoreScheme::GoogleCloudStorage => {
            use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey as Key};
            http.pin(&client_options)?;
            let mut builder =
                GoogleCloudStorageBuilder::new().with_url(url.to_string()).with_client_options(client_options).with_http_connector(http.clone()).with_retry(retry);
            for (key, value) in options {
                if let Some(k) = known_option("google_", key.as_ref())? {
                    builder = builder.with_config(k, value);
                }
            }
            let bucket = url.host_str().ok_or_else(|| config_error("a gs:// URL names its bucket"))?.to_string();
            let base = google_base(builder.get_config_value(&Key::ServiceAccountKey), builder.get_config_value(&Key::ServiceAccount))?;
            let store = Arc::new(builder.build()?);
            let ops = GcsOps::new(Arc::clone(&store), base, bucket, client()?);
            (Arc::new(GcsStore::new(store, ops.clone())), Some(StoreOps::Gcs(ops)))
        }
        s => return Err(config_error(format!("feature for {s:?} not enabled"))),
    };
    Ok(Opened { store, ops, path })
}

/// The provider's own option `key` names, `None` for another provider's. One of this provider's (`prefix`) that it does not know is a misspelling,
/// and is refused: ignored, it would surface as some other fault, or not at all.
fn known_option<K: std::str::FromStr>(prefix: &str, key: &str) -> Result<Option<K>, object_store::Error> {
    match key.parse() {
        Ok(k) => Ok(Some(k)),
        Err(_) if key.starts_with(prefix) => Err(config_error(format!("unknown option {key}"))),
        Err(_) => Ok(None),
    }
}

/// The container, and the account when the URL names it: `az://container/path` (the account is `[azure] storage_account_name`) or
/// `https://account.blob.core.windows.net/container/path`.
struct AzureUrl {
    account: Option<String>,
    container: String,
}

impl AzureUrl {
    fn parse(url: &Url) -> Result<Self, object_store::Error> {
        let refused = || config_error(format!("{url}: an Azure URL is az://container/path or https://account.blob.core.windows.net/container/path"));
        let host = url.host_str().ok_or_else(refused)?;
        match url.scheme() {
            "az" => Ok(Self { account: None, container: host.to_string() }),
            "https" => {
                let account = host.strip_suffix(".blob.core.windows.net").ok_or_else(refused)?;
                let container = url.path_segments().and_then(|mut s| s.next()).filter(|c| !c.is_empty()).ok_or_else(refused)?;
                Ok(Self { account: Some(account.to_string()), container: container.to_string() })
            }
            _ => Err(refused()),
        }
    }
}

/// Google's address: the public one, unless the service account names another (`gcs_base_url`, as `object_store` reads it: an emulator).
fn google_base(key: Option<String>, file: Option<String>) -> Result<Url, object_store::Error> {
    #[derive(serde::Deserialize)]
    struct Account {
        gcs_base_url: Option<String>,
    }
    let text = match (key, file) {
        (Some(key), _) => Some(key),
        (None, Some(file)) => Some(std::fs::read_to_string(file).map_err(config_error)?),
        (None, None) => None,
    };
    let named = text.map(|t| serde_json::from_str::<Account>(&t)).transpose().map_err(config_error)?.and_then(|a| a.gcs_base_url);
    named.as_deref().unwrap_or("https://storage.googleapis.com").parse().map_err(config_error)
}

/// Set by ECS in a task that has a role. `AmazonS3Builder::new` does not read it (only `from_env` does), and without it a Fargate task asks the
/// instance metadata service, which it does not have.
const CONTAINER_CREDENTIALS: &str = "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI";

fn aws_builder<I, K, V>(url: &Url, options: I, client_options: ClientOptions, http: SharedHttp) -> object_store::aws::AmazonS3Builder
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: Into<String>,
{
    let mut builder = object_store::aws::AmazonS3Builder::new().with_url(url.to_string()).with_client_options(client_options).with_http_connector(http);
    if let Ok(uri) = std::env::var(CONTAINER_CREDENTIALS) {
        builder = builder.with_config(object_store::aws::AmazonS3ConfigKey::ContainerCredentialsRelativeUri, uri);
    }
    options.into_iter().fold(
        builder,
        |builder, (key, value)| match key.as_ref().parse() {
            Ok(k) => builder.with_config(k, value),
            Err(_) => builder,
        },
    )
}

/// The HTTP client of an S3 store, held so a [`S3Delete`] can send over it. `object_store` asks its connector for the client once, with the
/// [`ClientOptions`] of the store being built (timeouts, HTTP/1 only, shuffled addresses, no compression); this connector builds it the same way
/// and keeps it, and every store built on the same `SharedHttp` gets that one client. Stores built on one `SharedHttp` must carry the same
/// client options: the first build's win.
#[derive(Clone, Debug, Default)]
pub struct SharedHttp(Arc<std::sync::OnceLock<(HttpClient, ClientOptions)>>);

impl SharedHttp {
    /// Builds the one client from the store's own options, before `object_store` is asked for any. Without this the first ask wins, and for
    /// instance-role credentials the first ask is the metadata (IMDS) provider's, whose options carry a 1 s connect timeout
    /// (`ClientOptions::metadata_options`, aws/builder.rs): every S3 request then ran with a 1 s connect-plus-TLS bound, and a 300 ms-slower
    /// path to S3 failed all ten retries of a read. HTTP stays allowed, as the metadata provider needs it (the URL's scheme decides what is sent).
    fn pin(&self, options: &ClientOptions) -> object_store::Result<()> {
        if cfg!(feature = "mut_shared_http_unpinned") {
            return Ok(());
        }
        let options = options.clone().with_allow_http(true);
        let c = ReqwestConnector::default().connect(&options)?;
        self.0.get_or_init(|| (c, options));
        Ok(())
    }

    #[cfg(test)]
    fn connect_timeout(&self) -> Option<String> {
        self.0.get().and_then(|(_, o)| o.get_config_value(&object_store::ClientConfigKey::ConnectTimeout))
    }

    /// The client, once a store has been built on this.
    pub fn client(&self) -> Option<HttpClient> {
        self.0.get().map(|(c, _)| c.clone())
    }
}

impl HttpConnector for SharedHttp {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        if let Some((c, _)) = self.0.get() {
            return Ok(c.clone());
        }
        let c = ReqwestConnector::default().connect(options)?;
        // A concurrent first build keeps the winner's client: both are built from the same options.
        Ok(self.0.get_or_init(|| (c, options.clone())).0.clone())
    }
}

static CONDITIONAL_DELETE_TIMEOUTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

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
    pub fn new(store: Arc<object_store::aws::AmazonS3>, region: Option<String>, http: HttpClient) -> Self {
        Self { store, region: region.unwrap_or_else(|| "us-east-1".into()), http }
    }

    pub(crate) fn store(&self) -> &object_store::aws::AmazonS3 {
        &self.store
    }

    /// The signed request: `DELETE <url>` with `If-Match: <etag>`.
    pub fn request(
        &self,
        url: &Url,
        etag: &str,
        credential: &object_store::aws::AwsCredential,
    ) -> Result<object_store::client::HttpRequest, String> {
        let mut req = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::empty());
        *req.method_mut() = http::Method::DELETE;
        *req.uri_mut() = url.as_str().parse().map_err(|e: http::uri::InvalidUri| e.to_string())?;
        // Mutation: the version is not asked for, so the delete is unconditional.
        if !cfg!(feature = "mut_sweep_ignores_version") {
            req.headers_mut().insert(http::header::IF_MATCH, http::HeaderValue::from_str(etag).map_err(|e| e.to_string())?);
        }
        object_store::aws::AwsAuthorizer::new(credential, "s3", &self.region).authorize(&mut req, None);
        Ok(req)
    }

    async fn object_url(&self, key: &Path) -> Result<Url, String> {
        use object_store::signer::Signer;
        let mut url = self.store.signed_url(http::Method::GET, key, Duration::from_secs(60)).await.map_err(|e| e.to_string())?;
        url.set_query(None);
        Ok(url)
    }

    /// Delete `key` only if it is still at `etag`: `Ok(true)` removed or already gone, `Ok(false)` replaced since. This call bypasses `object_store`'s
    /// retry, so a 5xx (S3's 503 SlowDown on a hot prefix) or a transport error is sent again here, signed afresh, after a jittered doubling wait,
    /// `attempts::Site::ConditionalDelete` times at most. Safe to repeat: a delete that applied answers 404 (done). A 412 or any other status is final.
    pub async fn delete_if_match(&self, key: &Path, etag: &str) -> Result<bool, String> {
        crate::store_ops::retried_delete(|| self.delete_if_match_once(key, etag)).await
    }

    /// One conditional DELETE: `Ok(Ok(done))` the answer, `Ok(Err(status))` a status that is not an answer, `Err` no answer.
    async fn delete_if_match_once(&self, key: &Path, etag: &str) -> Result<Result<bool, u16>, String> {
        let credential = self.store.credentials().get_credential().await.map_err(|e| e.to_string())?;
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
        let credential = self.store.credentials().get_credential().await.map_err(|e| e.to_string())?;
        let mut url = self.object_url(key).await?;
        {
            let mut q = url.query_pairs_mut();
            for (k, v) in query {
                q.append_pair(k, v);
            }
        }
        let mut req = object_store::client::HttpRequest::new(object_store::client::HttpRequestBody::from(body));
        *req.method_mut() = method;
        *req.uri_mut() = url.as_str().parse().map_err(|e: http::uri::InvalidUri| e.to_string())?;
        for (k, v) in headers {
            req.headers_mut().insert(*k, http::HeaderValue::from_str(v).map_err(|e| e.to_string())?);
        }
        object_store::aws::AwsAuthorizer::new(&credential, "s3", &self.region).authorize(&mut req, None);
        let resp = self.http.execute(req).await.map_err(|e| e.to_string())?;
        let (parts, body) = resp.into_parts();
        let text = String::from_utf8(body.bytes().await.map_err(|e| e.to_string())?.to_vec()).map_err(|e| e.to_string())?;
        Ok((parts.status.as_u16(), parts.headers, text))
    }

    /// Start a multipart upload of `key` whose completion is create-only (clause C1-mp, DESIGN-v5.1 s3.4): the one multipart path of the
    /// daemon, which the packs and the store probe both go through (`object_store`'s own completion is unconditional, aws/mod.rs:441).
    pub async fn begin_create_only(&self, key: &Path) -> object_store::Result<S3CreateOnlyUpload> {
        let generic = |e: String| object_store::Error::Generic { store: "S3", source: e.into() };
        let (status, _, xml) = self.send(http::Method::POST, key, &[("uploads", "")], &[], bytes::Bytes::new()).await.map_err(generic)?;
        if status != 200 {
            return Err(generic(format!("CreateMultipartUpload returned {status}")));
        }
        let upload_id = xml_tag(&xml, "UploadId").ok_or_else(|| generic("CreateMultipartUpload answered no UploadId".to_string()))?;
        Ok(S3CreateOnlyUpload { ops: self.clone(), key: key.clone(), upload_id, next: 0, etags: Default::default() })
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
    object_store::Error::Generic { store: "S3", source: e.into() }
}

#[async_trait::async_trait]
impl object_store::MultipartUpload for S3CreateOnlyUpload {
    fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
        let idx = self.next;
        self.next += 1;
        self.etags.lock().unwrap().push(None);
        let (ops, key, id, etags) = (self.ops.clone(), self.key.clone(), self.upload_id.clone(), Arc::clone(&self.etags));
        Box::pin(async move {
            let part = (idx + 1).to_string();
            let (status, headers, _) =
                ops.send(http::Method::PUT, &key, &[("partNumber", &part), ("uploadId", &id)], &[], bytes::Bytes::from(data)).await.map_err(s3_err)?;
            if status != 200 {
                return Err(s3_err(format!("UploadPart returned {status}")));
            }
            let etag = headers.get(http::header::ETAG).ok_or_else(|| s3_err("UploadPart answered no ETag"))?.to_str().map_err(|_| s3_err("UploadPart answered an ETag that is not text"))?;
            etags.lock().unwrap()[idx] = Some(etag.to_string());
            Ok(())
        })
    }

    async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
        let mut body = String::from("<CompleteMultipartUpload>");
        for (i, etag) in self.etags.lock().unwrap().iter().enumerate() {
            let etag = etag.as_ref().ok_or_else(|| s3_err(format!("part {} never landed", i + 1)))?;
            body.push_str(&format!("<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>", i + 1));
        }
        body.push_str("</CompleteMultipartUpload>");
        // Mutation: the completion is unconditional, as the packs' was.
        let cond: &[(&'static str, &str)] = if cfg!(feature = "mut_multipart_unconditional") { &[] } else { &[("if-none-match", "*")] };
        let (status, _, xml) = self.ops.send(http::Method::POST, &self.key, &[("uploadId", &self.upload_id)], cond, body.into()).await.map_err(s3_err)?;
        let exists = || object_store::Error::AlreadyExists { path: self.key.to_string(), source: "CompleteMultipartUpload: the key holds an object (412)".into() };
        match status {
            412 => Err(exists()),
            // CompleteMultipartUpload may answer 200 and carry the failure in the body.
            200 => match xml_tag(&xml, "Code").as_deref() {
                None => Ok(object_store::PutResult { e_tag: xml_tag(&xml, "ETag"), version: None }),
                Some("PreconditionFailed") => Err(exists()),
                Some("NotImplemented") => Err(s3_err("CompleteMultipartUpload returned 501")),
                Some(code) => Err(s3_err(format!("CompleteMultipartUpload answered {code}"))),
            },
            s => Err(s3_err(format!("CompleteMultipartUpload returned {s}"))),
        }
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        match self.ops.send(http::Method::DELETE, &self.key, &[("uploadId", &self.upload_id)], &[], bytes::Bytes::new()).await.map_err(s3_err)? {
            (204, _, _) => Ok(()),
            (404, _, _) => Err(object_store::Error::NotFound { path: self.key.to_string(), source: "the upload is gone".into() }),
            (s, _, _) => Err(s3_err(format!("AbortMultipartUpload returned {s}"))),
        }
    }
}

impl std::fmt::Debug for S3CreateOnlyUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S3CreateOnlyUpload({}, {})", self.key, self.upload_id)
    }
}

/// The S3 or Azure store every GlideFS reader and writer holds: `object_store`'s own, except that `put_multipart_opts` starts a create-only
/// upload ([`StoreOps::begin_create_only`]). `object_store`'s completion is unconditional (aws/mod.rs:441, no mode in `PutMultipartOptions`), so a
/// pack completed through it could replace an object: there is no unconditional multipart path left to take.
#[derive(Debug)]
pub struct CreateOnlyStore<S> {
    inner: Arc<S>,
    ops: StoreOps,
}

impl<S: ObjectStore> std::fmt::Display for CreateOnlyStore<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[async_trait::async_trait]
impl<S: ObjectStore> ObjectStore for CreateOnlyStore<S> {
    async fn put_opts(&self, l: &Path, p: object_store::PutPayload, o: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(&self, l: &Path, _o: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.ops.begin_create_only(l).await
    }
    async fn get_opts(&self, l: &Path, o: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(l, o).await
    }
    async fn get_ranges(&self, l: &Path, r: &[std::ops::Range<u64>]) -> object_store::Result<Vec<bytes::Bytes>> {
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
    fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> {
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
    /// An S3 store on instance-role credentials (no keys) shares one HTTP client, and that client carries the store's connect timeout, not the
    /// 1 s `object_store` gives its metadata provider (which asks for a client first). Red without `SharedHttp::pin`.
    #[test]
    fn the_shared_client_keeps_the_stores_connect_timeout() {
        let url = Url::parse("s3://bucket/prefix").unwrap();
        let http = SharedHttp::default();
        let opts = vec![("aws_region".to_string(), "us-west-2".to_string())];
        open_store_on(&url, opts, Some(Duration::from_secs(7)), None, None, http.clone()).map(|_| ()).expect("builds");
        assert_eq!(http.connect_timeout().as_deref(), Some("7s"));
    }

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
                "az://container",
                (ObjectStoreScheme::MicrosoftAzure, ""),
            ),
            (
                "az://container/path",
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
        parse_url_opts(&url, Vec::<(String, String)>::new(), None, Some(Duration::from_secs(request_timeout_secs))).map(|_| ())
    }

    /// The store write slack is built from the client's real timeout: the default fits, and a config with a longer request timeout is refused
    /// at startup with a typed error (`snapshot_owner::store_config_admitted`; `mut_store_config_unchecked` admits it).
    #[test]
    fn a_store_config_that_breaks_the_slack_is_refused() {
        assert!(DEFAULT_REQUEST_TIMEOUT.as_secs() <= glidefs_kernels::snapshot_owner::REQUEST_TIMEOUT_SECS);
        parse(300).expect("the default request timeout is admitted");
        match parse(301) {
            Err(object_store::Error::Generic { source, .. }) => {
                assert!(source.downcast_ref::<StoreConfigRefused>().is_some(), "{source}");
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
        let at = lock.find("name = \"object_store\"").expect("object_store in Cargo.lock");
        assert!(lock[at..].lines().nth(1).unwrap().contains("version = \"0.12.5\""), "object_store moved: re-read its signing (see this test's doc)");
    }

    /// A write is signed after the gate: the cut's hold carries the request's issue time, `snapshot_owned` feeds `hold.may_write()` (`cut_may_write`) to
    /// every `cut_plan::step`, and the plan emits a marker or snapshot write only while the request may write
    /// (`cut_plan::thm_an_expired_cut_writes_nothing`); the store asks the same hold again right before each send, and the signing happens inside that
    /// send (`a_removed_closed_marker_has_no_late_cut_to_stop`: `write_at <= signed_at`). A store write outside the plan's `Next` arms, a step that
    /// does not take the hold's answer, or a send with no check before it, turns this red.
    #[test]
    fn every_owned_write_is_gated_before_it_is_signed() {
        let flush = include_str!("block/write_cache/flush.rs");
        let start = flush.find("pub async fn snapshot_owned").expect("snapshot_owned");
        let body = &flush[start..];
        let body = &body[..body.find("pub(crate) async fn owned_cut_answer").expect("end")];
        let mint = body.find(".hold().for_cut(owner.map(|_| started))").expect("the hold does not carry the issue time");
        let steps: Vec<usize> = body.match_indices("step(cut, obs,").map(|(at, _)| at).collect();
        assert!(!steps.is_empty(), "the plan is not stepped");
        for at in steps {
            assert!(mint < at, "the hold carries the issue time before the plan is stepped");
            assert!(body[at..].starts_with("step(cut, obs, hold.may_write())"), "a step without the gate");
        }
        let hold = include_str!("block/cut_hold.rs");
        let may = &hold[hold.find("fn may_write(").expect("may_write")..];
        assert!(may[..may.find("\n    }\n").expect("end")].contains("cut_may_write(start.elapsed().as_secs(), OWNED_CUT_REQUEST_BOUND_SECS)"), "the hold's answer is the kernel's");
        let store = include_str!("block/content_store.rs");
        for (sink, check, send) in [
            ("async fn put_json_guarded_for(", "check_cut(hold)?;", ".put_opts("),
            ("pub async fn put_snapshot(", "check_cut(_hold)?;", ".put_opts("),
            ("async fn put_empty_marker(", "check_cut(_hold)?;", ".put("),
        ] {
            let f = &store[store.find(sink).unwrap_or_else(|| panic!("no {sink}"))..];
            let sent = f.find(send).unwrap_or_else(|| panic!("{sink} sends nothing"));
            let checked = f[..sent].rfind(check).unwrap_or_else(|| panic!("{sink} sends without asking the hold"));
            assert!(!f[checked..sent].contains(".await"), "{sink} waits between the check and the send");
        }
        for (write, arm) in [("put_cut_marker(", "Next::PutMarker {"), ("put_cut_manifest(", "Next::PutSnapshot {")] {
            let w = body.find(write).unwrap_or_else(|| panic!("no {write}"));
            let at = body[..w].rfind("Next::").unwrap_or_else(|| panic!("no plan arm before {write}"));
            assert!(body[at..].starts_with(arm), "{write} must sit in the plan's {arm} arm");
            assert!(body[at..w].lines().count() < 12, "the write must be the arm's own step: {write}");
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
            .with_retry(object_store::RetryConfig { max_retries: 0, ..Default::default() })
            .with_client_options(ClientOptions::default().with_allow_http(true).with_timeout(Duration::from_secs(1)))
            .build()
            .unwrap();
        let payload = PutPayload::from(vec![7u8; 64 * 1024 * 1024]);
        let put = store.put(&Path::from("x"), payload).await;
        assert!(put.is_err(), "the stalled PUT timed out");
        let (declared, received, end) = tokio::time::timeout(Duration::from_secs(30), server).await.expect("the store saw the connection").unwrap();
        assert!(end, "the client closed the connection");
        assert!(received < declared, "the client stopped sending: {received} of {declared} bytes arrived");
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
                    let Ok((sock, _)) = listener.accept().await else { return };
                    let fake = Arc::clone(&fake);
                    tokio::spawn(async move {
                        let svc = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                            let fake = Arc::clone(&fake);
                            async move {
                                let want = req.headers().get("if-match").map(|v| v.to_str().unwrap().to_string());
                                fake.asked.lock().unwrap().push(want.clone());
                                let injected = {
                                    let mut f = fake.fail.lock().unwrap();
                                    if f.0 > 0 { f.0 -= 1; Some(f.1) } else { None }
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
                                    hyper::Response::builder().status(status).body(http_body_util::Empty::<bytes::Bytes>::new()).unwrap(),
                                )
                            }
                        });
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
            .with_client_options(ClientOptions::default().with_allow_http(true).with_timeout(Duration::from_secs(30)))
            .with_http_connector(http.clone())
            .with_access_key_id("AKIDEXAMPLE")
            .with_secret_access_key("secret")
            .build()
            .unwrap();
        S3Delete::new(Arc::new(store), Some("eu-west-1".into()), http.client().expect("the store built a client"))
    }

    /// The conditional DELETE leaves an object a newer writer replaced (412) and removes the one at the version it read; a gone object is
    /// a finished delete. red under `mut_sweep_ignores_version`, which sends no `If-Match`.
    #[tokio::test]
    async fn the_conditional_delete_leaves_a_replaced_object() {
        let fake = Arc::new(fake_s3::Fake { etag: std::sync::Mutex::new(Some("\"v2\"".into())), asked: Default::default(), fail: Default::default() });
        let addr = fake_s3::serve(Arc::clone(&fake)).await;
        let d = s3_at(&format!("http://{addr}"));
        let key = Path::from("index/snapshots/vol@1.json");
        assert!(!d.delete_if_match(&key, "\"v1\"").await.unwrap(), "a stale version is a newer writer's object");
        assert_eq!(fake.etag.lock().unwrap().as_deref(), Some("\"v2\""), "the replacement survives");
        assert!(d.delete_if_match(&key, "\"v2\"").await.unwrap());
        assert!(fake.etag.lock().unwrap().is_none(), "the current version is removed");
        assert!(d.delete_if_match(&key, "\"v2\"").await.unwrap(), "a repeat finds it gone");
        assert!(fake.asked.lock().unwrap().iter().all(|h| h.is_some()), "every DELETE carried If-Match");
    }

    /// A conditional DELETE answered 503 (SlowDown) is sent again and lands when the store recovers; a 412 is never repeated, and a store that
    /// keeps throttling gets exactly `bound(ConditionalDelete)` tries. red under `mut_attempts_unbounded` (it never gives up) and when the
    /// retry is removed (the first 503 is the answer).
    #[tokio::test]
    async fn a_throttled_conditional_delete_is_sent_again_and_a_412_is_not() {
        let fake = Arc::new(fake_s3::Fake { etag: std::sync::Mutex::new(Some("\"v2\"".into())), asked: Default::default(), fail: std::sync::Mutex::new((3, 503)) });
        let addr = fake_s3::serve(Arc::clone(&fake)).await;
        let d = s3_at(&format!("http://{addr}"));
        let key = Path::from("heads/vol");
        assert!(d.delete_if_match(&key, "\"v2\"").await.unwrap(), "lands after three 503s");
        assert_eq!(fake.asked.lock().unwrap().len(), 4);
        assert!(fake.etag.lock().unwrap().is_none());

        *fake.etag.lock().unwrap() = Some("\"v9\"".into());
        fake.asked.lock().unwrap().clear();
        assert!(!d.delete_if_match(&key, "\"v2\"").await.unwrap());
        assert_eq!(fake.asked.lock().unwrap().len(), 1, "a 412 is a newer writer's answer: one try");

        *fake.fail.lock().unwrap() = (1000, 503);
        fake.asked.lock().unwrap().clear();
        // An unbounded retry never ends: the timeout turns that hang into a loud failure.
        let err = tokio::time::timeout(Duration::from_secs(30), d.delete_if_match(&key, "\"v9\"")).await.expect("a throttled delete ends within the bound").unwrap_err();
        assert!(err.contains("503"), "{err}");
        assert_eq!(fake.asked.lock().unwrap().len() as u32, glidefs_kernels::attempts::bound(glidefs_kernels::attempts::Site::ConditionalDelete));

        *fake.fail.lock().unwrap() = (1000, 409);
        fake.asked.lock().unwrap().clear();
        assert!(d.delete_if_match(&key, "\"v9\"").await.is_err());
        assert_eq!(fake.asked.lock().unwrap().len(), 1, "a 409 is a racing writer, not a throttle: one try");
    }

    /// A DELETE that never answers is a try with no answer: it times out, is repeated `bound(ConditionalDelete)` times, counted, and the call
    /// ends in an error (the purge books it owed) within the bound. red under `mut_attempts_unbounded` and when `send` has no timeout (hangs).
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
            .with_client_options(ClientOptions::default().with_allow_http(true).with_timeout(Duration::from_millis(100)))
            .with_http_connector(http.clone())
            .with_access_key_id("AKIDEXAMPLE")
            .with_secret_access_key("secret")
            .build()
            .unwrap();
        let d = S3Delete::new(Arc::new(store), Some("eu-west-1".into()), http.client().expect("the store built a client"));
        let before = conditional_delete_timeouts();
        let r = tokio::time::timeout(Duration::from_secs(30), d.delete_if_match(&Path::from("heads/vol"), "\"v1\"")).await.expect("the call ends within the bound");
        assert!(r.is_err());
        let tries = glidefs_kernels::attempts::bound(glidefs_kernels::attempts::Site::ConditionalDelete);
        assert!(conditional_delete_timeouts() - before >= u64::from(tries), "every try timed out and was counted");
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
        pub fn store(addr: std::net::SocketAddr) -> super::super::CreateOnlyStore<object_store::aws::AmazonS3> {
            let http = super::super::SharedHttp::default();
            let store = object_store::aws::AmazonS3Builder::new()
                .with_region("eu-west-1")
                .with_bucket_name("bk")
                .with_endpoint(format!("http://{addr}"))
                .with_client_options(object_store::ClientOptions::default().with_allow_http(true).with_timeout(std::time::Duration::from_secs(30)))
                .with_http_connector(http.clone())
                .with_access_key_id("AKIDEXAMPLE")
                .with_secret_access_key("secret")
                .build()
                .unwrap();
            let store = Arc::new(store);
            let ops = crate::store_ops::StoreOps::S3(super::super::S3Delete::new(Arc::clone(&store), Some("eu-west-1".into()), http.client().expect("the store built a client")));
            super::super::CreateOnlyStore { inner: store, ops }
        }
        pub async fn serve(fake: Arc<Fake>) -> std::net::SocketAddr {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                loop {
                    let Ok((sock, _)) = listener.accept().await else { return };
                    let fake = Arc::clone(&fake);
                    tokio::spawn(async move {
                        let svc = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                            let fake = Arc::clone(&fake);
                            async move {
                                let method = req.method().to_string();
                                let query = req.uri().query().unwrap_or("").to_string();
                                let inm = req.headers().get("if-none-match").map(|v| v.to_str().unwrap().to_string());
                                let body = http_body_util::BodyExt::collect(req.into_body()).await.map(|b| b.to_bytes().len() as u64).unwrap_or(0);
                                fake.asked.lock().unwrap().push((method.clone(), query.clone(), inm.clone()));
                                let resp = hyper::Response::builder();
                                let (resp, body) = match (method.as_str(), query.as_str()) {
                                    ("POST", "uploads=") => (resp.status(200), "<InitiateMultipartUploadResult><UploadId>up1</UploadId></InitiateMultipartUploadResult>"),
                                    ("PUT", q) if q.contains("partNumber=") => {
                                        *fake.staged.lock().unwrap() += body;
                                        (resp.status(200).header("etag", "\"part\""), "")
                                    }
                                    ("HEAD", _) => {
                                        if *fake.exists.lock().unwrap() {
                                            (
                                                resp.status(200)
                                                    .header("content-length", fake.size.lock().unwrap().to_string())
                                                    .header("etag", "\"obj\"")
                                                    .header("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT"),
                                                "",
                                            )
                                        } else {
                                            (resp.status(404), "")
                                        }
                                    }
                                    ("POST", _) => {
                                        let mut exists = fake.exists.lock().unwrap();
                                        if fake.enforces && inm.as_deref() == Some("*") && *exists {
                                            (resp.status(412), "")
                                        } else {
                                            *exists = true;
                                            *fake.size.lock().unwrap() = std::mem::take(&mut *fake.staged.lock().unwrap());
                                            (resp.status(200), "<CompleteMultipartUploadResult><ETag>\"obj\"</ETag></CompleteMultipartUploadResult>")
                                        }
                                    }
                                    ("DELETE", _) => (resp.status(204), ""),
                                    _ => (resp.status(400), ""),
                                };
                                Ok::<_, std::convert::Infallible>(resp.body(http_body_util::Full::new(bytes::Bytes::from(body))).unwrap())
                            }
                        });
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
        let fake = Arc::new(fake_mp::Fake { enforces: true, exists: Default::default(), size: Default::default(), staged: Default::default(), asked: Default::default() });
        let addr = fake_mp::serve(Arc::clone(&fake)).await;
        use crate::metastore::CreateOnlyMultipart;
        let d = StoreOps::S3(s3_at(&format!("http://{addr}")));
        let key = Path::from("probe/mp");
        assert!(d.complete_create_only(&key, bytes::Bytes::from_static(b"x")).await.unwrap(), "an absent key is created");
        assert!(!d.complete_create_only(&key, bytes::Bytes::from_static(b"y")).await.unwrap(), "a present key is refused");
        let asked = fake.asked.lock().unwrap();
        let completions: Vec<_> = asked.iter().filter(|(m, q, _)| m == "POST" && q.starts_with("uploadId")).collect();
        assert_eq!(completions.len(), 2);
        assert!(completions.iter().all(|(_, _, inm)| inm.as_deref() == Some("*")), "every completion carried If-None-Match: *: {completions:?}");
        assert_eq!(asked.iter().filter(|(m, _, _)| m == "DELETE").count(), 1, "the refused upload was aborted, the created one was not");
    }

    /// A 200 whose body is an `<Error>` is how S3 can answer a failed completion.
    #[test]
    fn a_completion_error_is_read_from_a_200_body() {
        assert_eq!(xml_tag("<Error><Code>PreconditionFailed</Code><Message>m</Message></Error>", "Code").as_deref(), Some("PreconditionFailed"));
        assert_eq!(xml_tag("<CompleteMultipartUploadResult><ETag>e</ETag></CompleteMultipartUploadResult>", "Code"), None);
    }

    /// The signed request carries `If-Match` as a signed header on the key's URL.
    #[tokio::test]
    async fn the_s3_delete_signs_if_match() {
        let d = s3_at("http://127.0.0.1:1");
        let cred = object_store::aws::AwsCredential { key_id: "AKIDEXAMPLE".into(), secret_key: "secret".into(), token: None };
        let url = d.object_url(&Path::from("a/b")).await.unwrap();
        let req = d.request(&url, "\"abc\"", &cred).unwrap();
        assert_eq!(req.method(), http::Method::DELETE);
        assert_eq!(req.headers().get("if-match").unwrap(), "\"abc\"");
        assert!(req.headers().get("authorization").unwrap().to_str().unwrap().contains("if-match"));
    }

    /// Against real S3 (`BEYOND_S3_TEST_BUCKET`, ambient AWS credentials; a live test outside the gate, run with `-- --ignored`): a delete at a
    /// stale ETag is refused and leaves the object, and at the current one removes it.
    /// Azure and Google open with conditional operations, and an option of theirs that is misspelled is refused by name.
    #[test]
    fn azure_and_google_open_and_refuse_a_misspelled_option() {
        let opts = |o: &[(&str, &str)]| o.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>();
        let azure = opts(&[("azure_storage_account_name", "acct"), ("azure_storage_account_key", "a2V5"), ("aws_region", "x")]);
        let google = opts(&[("google_service_account_key", r#"{"disable_oauth":true,"client_email":"","private_key":"","private_key_id":""}"#)]);
        for (url, good, bad) in [("az://box/p", &azure, "azure_account_nam"), ("https://acct.blob.core.windows.net/box/p", &azure, "azure_x"), ("gs://bk/p", &google, "google_x")] {
            let url: Url = url.parse().unwrap();
            let opened = open_store(&url, good.clone(), None, None, None).unwrap_or_else(|e| panic!("{url}: {e}"));
            opened.required_ops().unwrap();
            assert_eq!(opened.path.as_ref(), "p", "{url}");
            let with_bad = good.iter().cloned().chain(opts(&[(bad, "v")])).collect::<Vec<_>>();
            let err = open_store(&url, with_bad, None, None, None).err().expect("a misspelled option is refused");
            assert!(err.to_string().contains(bad), "{err}");
        }
    }

    /// A store with no conditional DELETE is refused where its caller is built (the daemon, the collector, every CLI), not at its first delete.
    #[test]
    fn a_store_with_no_conditional_delete_is_refused_at_construction() {
        for u in ["memory:///", "file:///tmp/glidefs-no-such-store"] {
            let url: Url = u.parse().unwrap();
            let err = open_store(&url, std::iter::empty::<(String, String)>(), None, None, None).unwrap().required_ops().err().expect("a store with no conditional DELETE is refused");
            assert!(err.to_string().contains("no conditional DELETE"), "{u}: {err}");
        }
    }

    #[tokio::test]
    #[ignore = "live: needs a real S3 bucket (BEYOND_S3_TEST_BUCKET)"]
    async fn if_match_delete_against_real_s3() {
        use object_store::{ObjectStore, PutMode, PutOptions};
        let bucket = std::env::var("BEYOND_S3_TEST_BUCKET").expect("BEYOND_S3_TEST_BUCKET");
        let url: Url = format!("s3://{bucket}/glidefs-cond-delete").parse().unwrap();
        let (store, base) = parse_url_opts(&url, std::iter::empty::<(String, String)>(), None, None).unwrap();
        let d = open_store(&url, std::iter::empty::<(String, String)>(), None, None, None).unwrap().required_ops().expect("an S3 url");
        let key = base.child("probe");
        let first = store.put_opts(&key, "one".into(), PutOptions { mode: PutMode::Overwrite, ..Default::default() }).await.unwrap().e_tag.unwrap();
        let second = store.put_opts(&key, "two".into(), PutOptions { mode: PutMode::Overwrite, ..Default::default() }).await.unwrap().e_tag.unwrap();
        assert_ne!(first, second);
        assert!(!d.delete_if_match(&key, &first).await.unwrap(), "the 412");
        assert!(store.get(&key).await.is_ok(), "the object is still there");
        assert!(d.delete_if_match(&key, &second).await.unwrap());
        assert!(matches!(store.get(&key).await, Err(object_store::Error::NotFound { .. })));
    }
}
