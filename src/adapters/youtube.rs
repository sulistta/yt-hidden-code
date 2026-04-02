use chrono::{DateTime, Utc};
use feed_rs::parser;
use reqwest::Client;

use crate::{
    Result,
    config::IngestConfig,
    domain::{ChannelRecord, DiscoveredVideo, VideoDiscoverySource},
    error::AppError,
};

#[derive(Debug, Clone)]
pub struct YoutubeFeedDiscovery {
    client: Client,
    feed_base_url: String,
}

impl YoutubeFeedDiscovery {
    pub fn new(config: &IngestConfig) -> Result<Self> {
        let client = Client::builder()
            .user_agent(config.user_agent.clone())
            .timeout(std::time::Duration::from_secs(
                config.request_timeout_seconds,
            ))
            .build()?;

        Ok(Self {
            client,
            feed_base_url: config.youtube_feed_base.clone(),
        })
    }

    fn feed_url(&self, channel: &ChannelRecord) -> String {
        channel
            .feed_url
            .clone()
            .unwrap_or_else(|| format!("{}?channel_id={}", self.feed_base_url, channel.external_id))
    }
}

#[async_trait::async_trait]
impl VideoDiscoverySource for YoutubeFeedDiscovery {
    async fn discover_channel(&self, channel: &ChannelRecord) -> Result<Vec<DiscoveredVideo>> {
        let body = self
            .client
            .get(self.feed_url(channel))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;

        let feed = parser::parse(body.as_bytes())
            .map_err(|error| AppError::Parse(format!("failed to parse youtube feed: {error}")))?;
        let mut discovered = Vec::new();

        for entry in feed.entries {
            let published_at = entry.published.or(entry.updated).ok_or_else(|| {
                AppError::Parse("feed entry missing published timestamp".to_string())
            })?;

            let url = entry
                .links
                .iter()
                .find(|link| link.rel.as_deref() == Some("alternate"))
                .or_else(|| entry.links.first())
                .map(|link| link.href.clone())
                .ok_or_else(|| AppError::Parse("feed entry missing video URL".to_string()))?;

            let external_id = extract_video_id(&entry.id, &url)?;
            let title = entry
                .title
                .map(|title| title.content)
                .unwrap_or_else(|| external_id.clone());
            let description = entry.summary.map(|content| content.content);

            discovered.push(DiscoveredVideo {
                external_id: external_id.clone(),
                url,
                title,
                description,
                published_at: DateTime::<Utc>::from(published_at),
                thumbnail_url: Some(format!(
                    "https://i.ytimg.com/vi/{external_id}/hqdefault.jpg"
                )),
            });
        }

        discovered.sort_by_key(|video| video.published_at);
        Ok(discovered)
    }
}

pub fn extract_video_id(entry_id: &str, url: &str) -> Result<String> {
    if let Some(stripped) = entry_id.rsplit(':').next() {
        if stripped.len() >= 8
            && stripped.chars().all(|character| {
                character.is_ascii_alphanumeric() || character == '-' || character == '_'
            })
        {
            return Ok(stripped.to_string());
        }
    }

    if let Some(position) = url.find("v=") {
        let candidate = &url[position + 2..];
        let end = candidate.find('&').unwrap_or(candidate.len());
        return Ok(candidate[..end].to_string());
    }

    Err(AppError::Parse(format!(
        "could not extract video id from feed entry `{entry_id}`"
    )))
}

pub fn extract_video_id_from_url(url: &str) -> Result<String> {
    extract_video_id(url, url)
}

#[cfg(test)]
mod tests {
    use crate::error::AppError;

    #[test]
    fn extracts_video_id_from_feed_id() {
        let id = super::extract_video_id(
            "yt:video:abc123XYZ09",
            "https://www.youtube.com/watch?v=abc123XYZ09",
        )
        .unwrap();
        assert_eq!(id, "abc123XYZ09");
    }

    #[test]
    fn rejects_unknown_video_id_shape() {
        let error = super::extract_video_id("broken", "https://example.com/video")
            .err()
            .unwrap();
        assert!(matches!(error, AppError::Parse(_)));
    }
}
