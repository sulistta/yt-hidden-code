use std::path::PathBuf;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;

#[derive(Debug, Clone, FromRow)]
pub struct ChannelRecord {
    pub id: i64,
    pub source_kind: String,
    pub external_id: String,
    pub label: String,
    pub feed_url: Option<String>,
    pub active: i64,
    pub poll_interval_seconds: i64,
    pub last_polled_at: Option<String>,
    pub last_successful_poll_at: Option<String>,
    pub last_seen_published_at: Option<String>,
    pub last_error_at: Option<String>,
    pub last_error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct VideoRecord {
    pub id: i64,
    pub channel_id: i64,
    pub external_id: String,
    pub url: String,
    pub title: String,
    pub description: Option<String>,
    pub published_at: String,
    pub duration_seconds: Option<i64>,
    pub thumbnail_url: Option<String>,
    pub ingested_at: String,
    pub first_seen_at: String,
    pub last_processed_at: Option<String>,
    pub last_error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct JobRecord {
    pub id: i64,
    pub job_type: String,
    pub entity_type: String,
    pub entity_id: i64,
    pub status: String,
    pub priority: i64,
    pub scheduled_at: String,
    pub available_at: String,
    pub leased_at: Option<String>,
    pub lease_expires_at: Option<String>,
    pub worker_id: Option<String>,
    pub attempt_count: i64,
    pub max_attempts: i64,
    pub idempotency_key: String,
    pub payload_json: Option<String>,
    pub last_error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct NotificationRecord {
    pub id: i64,
    pub detected_code_id: i64,
    pub channel: String,
    pub dedupe_key: String,
    pub status: String,
    pub attempt_count: i64,
    pub last_attempt_at: Option<String>,
    pub next_retry_at: Option<String>,
    pub response_code: Option<i64>,
    pub response_body: Option<String>,
    pub payload_json: String,
    pub created_at: String,
    pub updated_at: String,
    pub sent_at: Option<String>,
}

#[derive(Debug, Clone, FromRow)]
pub struct VideoStatusSummary {
    pub video_id: i64,
    pub external_id: String,
    pub url: String,
    pub title: String,
    pub duration_seconds: Option<i64>,
    pub processing_state: Option<String>,
    pub processing_stage: Option<String>,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub last_processed_at: Option<String>,
    pub video_error_message: Option<String>,
    pub processing_error_message: Option<String>,
    pub frame_candidate_count: i64,
    pub ocr_observation_count: i64,
    pub detected_code_count: i64,
    pub notification_count: i64,
}

#[derive(Debug, Clone, FromRow)]
pub struct DetectedCodeSummary {
    pub id: i64,
    pub normalized_code: String,
    pub confidence_score: f64,
    pub status: String,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredVideo {
    pub external_id: String,
    pub url: String,
    pub title: String,
    pub description: Option<String>,
    pub published_at: DateTime<Utc>,
    pub thumbnail_url: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ResolvedVideoAsset {
    pub path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct FrameExtractionPlan {
    pub pass_kind: PassKind,
    pub start_seconds: Option<f64>,
    pub end_seconds: Option<f64>,
    pub fps: Option<f64>,
    pub scale_width: u32,
    pub scene_threshold: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassKind {
    Baseline,
    SceneRelevant,
    DenseWindow,
}

impl PassKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::SceneRelevant => "scene_change",
            Self::DenseWindow => "dense_window",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExtractedFrame {
    pub path: PathBuf,
    pub timestamp_ms: i64,
    pub pass_kind: PassKind,
    pub selection_reason: String,
}

#[derive(Debug, Clone)]
pub struct OcrLine {
    pub text: String,
    pub mean_confidence: f64,
}

#[derive(Debug, Clone)]
pub struct OcrResult {
    pub engine: String,
    pub variant: String,
    pub raw_text: String,
    pub normalized_text: String,
    pub mean_confidence: f64,
    pub token_count: usize,
    pub lines: Vec<OcrLine>,
}

#[derive(Debug, Clone)]
pub struct NotificationRequest {
    pub webhook_url: String,
    pub username: String,
    pub mention: String,
    pub channel_name: String,
    pub video_title: String,
    pub video_url: String,
    pub video_timestamp_ms: i64,
    pub code: String,
    pub confidence_score: f64,
    pub pattern: String,
    pub evidence_summary: String,
    pub detection_id: i64,
}

#[derive(Debug, Clone)]
pub struct NotificationDelivery {
    pub status_code: u16,
    pub body: String,
}
