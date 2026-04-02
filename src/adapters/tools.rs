use std::path::PathBuf;

use reqwest::Client;

use crate::{Result, config::ToolsConfig};

#[derive(Debug, Clone)]
pub struct ToolManager {
    config: ToolsConfig,
    client: Client,
}

impl ToolManager {
    pub fn new(config: &ToolsConfig) -> Result<Self> {
        Ok(Self {
            config: config.clone(),
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(180))
                .build()?,
        })
    }

    pub fn ytdlp_path(&self) -> PathBuf {
        self.config.ytdlp_path.clone()
    }

    pub fn has_ytdlp(&self) -> bool {
        self.config.ytdlp_exists()
    }

    pub fn prefer_local_ytdlp(&self) -> bool {
        self.config.prefer_local_ytdlp
    }

    pub fn ytdlp_js_runtime(&self) -> Option<String> {
        let trimmed = self.config.ytdlp_js_runtime.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    }

    pub async fn fetch_ytdlp(&self) -> Result<PathBuf> {
        if self.has_ytdlp() {
            return Ok(self.ytdlp_path());
        }

        let path = self.ytdlp_path();
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        let bytes = self
            .client
            .get(&self.config.ytdlp_url)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;

        let temp_path = path.with_extension("download");
        tokio::fs::write(&temp_path, &bytes).await?;
        set_executable_if_supported(&temp_path).await?;
        tokio::fs::rename(&temp_path, &path).await?;
        set_executable_if_supported(&path).await?;
        Ok(path)
    }
}

async fn set_executable_if_supported(path: &PathBuf) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = tokio::fs::metadata(path).await?.permissions();
        permissions.set_mode(0o755);
        tokio::fs::set_permissions(path, permissions).await?;
    }

    Ok(())
}
