pub use oci_client::Reference;
pub use oci_client::config::{Architecture as Arch, Os};
pub use oci_client::manifest::{OciDescriptor, OciImageIndex, OciImageManifest};

/// Credentials for registry authentication.
#[derive(Clone, Debug)]
pub enum Credentials {
    /// No authentication (anonymous pull).
    Anonymous,
    /// Username + password (or personal access token).
    UsernamePassword { username: String, password: String },
}

impl From<&Credentials> for oci_client::secrets::RegistryAuth {
    fn from(creds: &Credentials) -> Self {
        match creds {
            Credentials::Anonymous => oci_client::secrets::RegistryAuth::Anonymous,
            Credentials::UsernamePassword { username, password } => {
                oci_client::secrets::RegistryAuth::Basic(username.clone(), password.clone())
            }
        }
    }
}

/// A resolved image: manifest + config + layer descriptors. Its fields are private and only [`RegistryClient::resolve`](crate::RegistryClient::resolve)
/// builds one, so whatever takes a `ResolvedImage` (`glidefs::oci::pull_image`) works on one manifest the caller resolved once, never on a tag.
pub struct ResolvedImage {
    manifest: OciImageManifest,
    manifest_digest: String,
    config: Vec<u8>,
    layers: Vec<OciDescriptor>,
}

impl ResolvedImage {
    pub(crate) fn new(
        manifest: OciImageManifest,
        manifest_digest: String,
        config: Vec<u8>,
        layers: Vec<OciDescriptor>,
    ) -> Self {
        Self {
            manifest,
            manifest_digest,
            config,
            layers,
        }
    }

    /// A resolved image with no registry behind it, for tests (feature `fixture`).
    #[cfg(feature = "fixture")]
    pub fn fixture(manifest_digest: &str, config: Vec<u8>, layers: Vec<OciDescriptor>) -> Self {
        Self {
            manifest: Default::default(),
            manifest_digest: manifest_digest.to_string(),
            config,
            layers,
        }
    }

    /// The image manifest.
    pub fn manifest(&self) -> &OciImageManifest {
        &self.manifest
    }
    /// The manifest digest (sha256:...).
    pub fn manifest_digest(&self) -> &str {
        &self.manifest_digest
    }
    /// Parsed image configuration (JSON bytes).
    pub fn config(&self) -> &[u8] {
        &self.config
    }
    /// Layer descriptors in bottom-to-top order.
    pub fn layers(&self) -> &[OciDescriptor] {
        &self.layers
    }
}
