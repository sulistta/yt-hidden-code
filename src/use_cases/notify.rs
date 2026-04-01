use crate::{
    Result,
    adapters::storage::SqliteStore,
    config::DiscordConfig,
    domain::{NotificationRequest, NotificationSender},
    error::AppError,
};

pub async fn deliver(
    store: &SqliteStore,
    sender: &dyn NotificationSender,
    config: &DiscordConfig,
    notification_id: i64,
) -> Result<()> {
    if !config.enabled {
        return Ok(());
    }

    if config.webhook_url.trim().is_empty() {
        return Err(AppError::InvalidConfig(
            "discord is enabled but webhook_url is empty".to_string(),
        ));
    }

    let notification = store.get_notification(notification_id).await?;
    if notification.status == "sent" {
        return Ok(());
    }

    let context = store.load_notification_context(notification_id).await?;
    let evidence_summary = if context.first_seen_ms == context.last_seen_ms {
        format!(
            "{} OCR hit(s) at {} ms",
            context.occurrence_count, context.first_seen_ms
        )
    } else {
        format!(
            "{} OCR hit(s) between {} ms and {} ms",
            context.occurrence_count, context.first_seen_ms, context.last_seen_ms
        )
    };

    let request = NotificationRequest {
        webhook_url: config.webhook_url.clone(),
        username: config.username.clone(),
        mention: config.mention.clone(),
        channel_name: context.channel_name,
        video_title: context.video_title,
        video_url: context.video_url,
        video_timestamp_ms: context.first_seen_ms,
        code: context.code,
        confidence_score: context.confidence_score,
        pattern: context.pattern,
        evidence_summary,
        detection_id: context.detection_id,
    };

    let delivery = sender.send(request).await?;
    store
        .mark_notification_sent(notification_id, delivery.status_code, &delivery.body)
        .await?;
    Ok(())
}
