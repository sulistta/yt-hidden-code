use chrono::{DateTime, Utc};
use tracing::{error, info};

use crate::{
    Result, adapters::storage::SqliteStore, config::ChannelConfig, domain::VideoDiscoverySource,
};

pub async fn run(
    store: &SqliteStore,
    discovery: &dyn VideoDiscoverySource,
    configured_channels: &[ChannelConfig],
) -> Result<usize> {
    store.sync_channels(configured_channels).await?;
    let channels = store.list_active_channels().await?;
    let mut inserted_count = 0usize;

    for channel in channels {
        store.mark_channel_poll_start(channel.id).await?;
        let discovery_result = discovery.discover_channel(&channel).await;
        let discovered_videos = match discovery_result {
            Ok(videos) => videos,
            Err(error) => {
                error!(channel_id = channel.id, error = %error, "channel discovery failed");
                store
                    .mark_channel_poll_error(channel.id, &error.to_string())
                    .await?;
                continue;
            }
        };

        let latest_published_at = discovered_videos
            .iter()
            .map(|video| video.published_at)
            .max();
        for video in discovered_videos {
            let outcome = store.upsert_video(channel.id, &video).await?;
            let job_key = format!("process_video:{}", outcome.video.id);
            let _ = store
                .enqueue_job(
                    "process_video",
                    "video",
                    outcome.video.id,
                    50,
                    &job_key,
                    None,
                )
                .await?;

            if outcome.inserted {
                inserted_count += 1;
            }
        }

        store
            .mark_channel_poll_success(channel.id, latest_published_at)
            .await?;
    }

    info!(inserted_count, "ingest cycle completed");
    Ok(inserted_count)
}

#[allow(dead_code)]
fn newer_than(last_seen: Option<&str>, published_at: DateTime<Utc>) -> bool {
    last_seen
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| published_at > value.with_timezone(&Utc))
        .unwrap_or(true)
}
