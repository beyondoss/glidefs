//! `glidefs fsck`: open the database as the daemon does and report what [`crate::fsck::check`] finds.
use crate::config::Settings;
use crate::fsck::{Depth, Severity, check};
use crate::parse_object_store::parse_url_opts;
use anyhow::{Context, Result};
use object_store::ObjectStore;
use std::path::PathBuf;
use std::sync::Arc;

pub async fn run_fsck(config_path: PathBuf, contents: bool, json: bool) -> Result<()> {
    let settings = Settings::from_file(&config_path).with_context(|| format!("Failed to load config from {}", config_path.display()))?;
    let url: url::Url = settings.storage.url.parse()?;
    let (objects, db_path) = parse_url_opts(&url, settings.cloud_provider_env_vars(), Some(settings.storage.connect_timeout()), Some(settings.storage.request_timeout()))?;
    let objects: Arc<dyn ObjectStore> = Arc::from(objects);
    let metastore = crate::metastore::open(
        &settings.metastore.clone().unwrap_or_default(),
        &url,
        settings.cloud_provider_env_vars(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
    )
    .await?;
    let depth = if contents { Depth::Contents } else { Depth::References };
    let found = check(&objects, &metastore, db_path.as_ref(), depth).await?;
    if json {
        println!("{}", serde_json::to_string_pretty(&found)?);
    } else {
        for f in &found.findings {
            println!("{:?} {} {} {}", f.severity, f.family, f.key, f.via);
        }
        println!("{} roots, {} objects, {} findings", found.roots, found.objects, found.findings.len());
    }
    let unread = found.findings.iter().any(|f| f.severity == Severity::Unreadable);
    anyhow::ensure!(!found.damaged(), "fsck: data is missing or damaged");
    anyhow::ensure!(!unread, "fsck: the check is incomplete: something could not be read");
    Ok(())
}
