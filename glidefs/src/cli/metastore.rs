//! `glidefs metastore pair`: the DynamoDB pairing (DESIGN-v5.1 s10), an operator act the daemon never performs.

use crate::config::Settings;
use anyhow::Context;
use std::path::PathBuf;

pub async fn run_pair(config_path: PathBuf, repair: bool) -> anyhow::Result<()> {
    let settings = Settings::from_file(&config_path)
        .with_context(|| format!("Failed to load config from {}", config_path.display()))?;
    crate::metastore::pair(
        &settings.metastore.clone().unwrap_or_default(),
        &settings.storage.url.parse()?,
        settings.cloud_provider_env_vars(),
        Some(settings.storage.connect_timeout()),
        Some(settings.storage.request_timeout()),
        repair,
    )
    .await?;
    println!("{}", if repair { "repaired" } else { "paired" });
    Ok(())
}
