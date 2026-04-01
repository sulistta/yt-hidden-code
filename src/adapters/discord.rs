use chrono::Utc;
use reqwest::Client;
use serde_json::json;

use crate::{
    Result,
    config::DiscordConfig,
    domain::{NotificationDelivery, NotificationRequest, NotificationSender},
    error::AppError,
};

#[derive(Debug, Clone)]
pub struct DiscordWebhookSender {
    client: Client,
}

impl DiscordWebhookSender {
    pub fn new(config: &DiscordConfig) -> Result<Self> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(
                config.request_timeout_seconds,
            ))
            .build()?;
        Ok(Self { client })
    }
}

#[async_trait::async_trait]
impl NotificationSender for DiscordWebhookSender {
    async fn send(&self, request: NotificationRequest) -> Result<NotificationDelivery> {
        let seconds = request.video_timestamp_ms / 1000;
        let timestamp_url = if request.video_url.contains('?') {
            format!("{}&t={}s", request.video_url, seconds)
        } else {
            format!("{}?t={}s", request.video_url, seconds)
        };
        let content = if request.mention.trim().is_empty() {
            serde_json::Value::Null
        } else {
            json!(request.mention)
        };
        let payload = json!({
            "username": request.username,
            "content": content,
            "embeds": [{
                "title": "Possible hidden code detected",
                "url": timestamp_url,
                "description": format!("Potential code `{}` detected in a monitored video.", request.code),
                "color": confidence_color(request.confidence_score),
                "timestamp": Utc::now().to_rfc3339(),
                "fields": [
                    { "name": "Channel", "value": request.channel_name, "inline": true },
                    { "name": "Video", "value": request.video_title, "inline": true },
                    { "name": "Code", "value": request.code, "inline": true },
                    { "name": "Confidence", "value": format!("{:.1}", request.confidence_score), "inline": true },
                    { "name": "Video Timestamp", "value": format_timestamp(seconds), "inline": true },
                    { "name": "Pattern", "value": request.pattern, "inline": true },
                    { "name": "Evidence", "value": request.evidence_summary, "inline": false },
                ],
                "footer": {
                    "text": format!("detection_id={}", request.detection_id)
                }
            }]
        });

        let response = self
            .client
            .post(&request.webhook_url)
            .json(&payload)
            .send()
            .await?;

        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            let retryable = status.as_u16() == 429 || status.is_server_error();
            return Err(AppError::Delivery {
                destination: "discord_webhook".to_string(),
                status: Some(status.as_u16()),
                message: body,
                retryable,
            });
        }

        Ok(NotificationDelivery {
            status_code: status.as_u16(),
            body,
        })
    }
}

fn confidence_color(score: f64) -> u32 {
    if score >= 90.0 {
        0x2ECC71
    } else if score >= 80.0 {
        0xF1C40F
    } else {
        0xE67E22
    }
}

fn format_timestamp(seconds: i64) -> String {
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let seconds = seconds % 60;
    format!("{hours:02}:{minutes:02}:{seconds:02}")
}

#[cfg(test)]
mod tests {
    #[test]
    fn formats_hh_mm_ss() {
        assert_eq!(super::format_timestamp(3661), "01:01:01");
    }
}
