use std::path::Path;

use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use sqlx::{
    FromRow, SqlitePool,
    migrate::Migrator,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};

use crate::{
    Result,
    config::{ChannelConfig, DatabaseConfig},
    domain::{
        ChannelRecord, DetectedCodeSummary, DiscoveredVideo, JobRecord, NotificationRecord,
        VideoRecord, VideoStatusSummary,
    },
    error::AppError,
};

static MIGRATOR: Migrator = sqlx::migrate!();

#[derive(Debug, Clone)]
pub struct SqliteStore {
    pool: SqlitePool,
}

#[derive(Debug, Clone)]
pub struct UpsertVideoOutcome {
    pub video: VideoRecord,
    pub inserted: bool,
}

#[derive(Debug, Clone, FromRow)]
pub struct NotificationContext {
    pub notification_id: i64,
    pub detection_id: i64,
    pub channel_name: String,
    pub video_title: String,
    pub video_url: String,
    pub code: String,
    pub confidence_score: f64,
    pub pattern: String,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
    pub occurrence_count: i64,
}

impl SqliteStore {
    pub async fn new(database: &DatabaseConfig) -> Result<Self> {
        if let Some(parent) = database.path().parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        let options = SqliteConnectOptions::new()
            .filename(database.path())
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .foreign_keys(true);

        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect_with(options)
            .await?;

        Ok(Self { pool })
    }

    pub async fn migrate(&self) -> Result<()> {
        MIGRATOR.run(&self.pool).await?;
        Ok(())
    }

    pub async fn ping(&self) -> Result<()> {
        let _: i64 = sqlx::query_scalar("SELECT 1").fetch_one(&self.pool).await?;
        Ok(())
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn sync_channels(&self, channels: &[ChannelConfig]) -> Result<()> {
        let now = now_rfc3339();
        for channel in channels {
            sqlx::query(
                r#"
                INSERT INTO channels (
                    source_kind,
                    external_id,
                    label,
                    feed_url,
                    active,
                    poll_interval_seconds,
                    created_at,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_kind, external_id) DO UPDATE SET
                    label = excluded.label,
                    feed_url = excluded.feed_url,
                    active = excluded.active,
                    poll_interval_seconds = excluded.poll_interval_seconds,
                    updated_at = excluded.updated_at
                "#,
            )
            .bind("youtube_rss")
            .bind(&channel.channel_id)
            .bind(&channel.label)
            .bind(channel.feed_url.as_deref())
            .bind(bool_to_i64(channel.active))
            .bind(channel.poll_interval_seconds)
            .bind(&now)
            .bind(&now)
            .execute(&self.pool)
            .await?;
        }

        Ok(())
    }

    pub async fn list_active_channels(&self) -> Result<Vec<ChannelRecord>> {
        let rows = sqlx::query_as::<_, ChannelRecord>(
            "SELECT * FROM channels WHERE active = 1 ORDER BY id ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn ensure_manual_channel(&self, label: &str) -> Result<ChannelRecord> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            INSERT INTO channels (
                source_kind,
                external_id,
                label,
                feed_url,
                active,
                poll_interval_seconds,
                created_at,
                updated_at
            )
            VALUES ('manual_url', 'manual_url', ?, NULL, 0, 0, ?, ?)
            ON CONFLICT(source_kind, external_id) DO UPDATE SET
                label = excluded.label,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(label)
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await?;

        self.get_channel_by_source("manual_url", "manual_url").await
    }

    pub async fn mark_channel_poll_start(&self, channel_id: i64) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query("UPDATE channels SET last_polled_at = ?, updated_at = ? WHERE id = ?")
            .bind(&now)
            .bind(&now)
            .bind(channel_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_channel_poll_success(
        &self,
        channel_id: i64,
        last_seen_published_at: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE channels
            SET
                last_successful_poll_at = ?,
                last_seen_published_at = COALESCE(?, last_seen_published_at),
                last_error_at = NULL,
                last_error_message = NULL,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(&now)
        .bind(last_seen_published_at.map(|value| value.to_rfc3339()))
        .bind(&now)
        .bind(channel_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_channel_poll_error(&self, channel_id: i64, error: &str) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE channels
            SET last_error_at = ?, last_error_message = ?, updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(&now)
        .bind(error)
        .bind(&now)
        .bind(channel_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn upsert_video(
        &self,
        channel_id: i64,
        discovered: &DiscoveredVideo,
    ) -> Result<UpsertVideoOutcome> {
        if let Some(existing) = sqlx::query_as::<_, VideoRecord>(
            "SELECT * FROM videos WHERE channel_id = ? AND external_id = ?",
        )
        .bind(channel_id)
        .bind(&discovered.external_id)
        .fetch_optional(&self.pool)
        .await?
        {
            let now = now_rfc3339();
            sqlx::query(
                r#"
                UPDATE videos
                SET
                    url = ?,
                    title = ?,
                    description = ?,
                    published_at = ?,
                    thumbnail_url = ?,
                    ingested_at = ?,
                    updated_at = ?
                WHERE id = ?
                "#,
            )
            .bind(&discovered.url)
            .bind(&discovered.title)
            .bind(discovered.description.as_deref())
            .bind(discovered.published_at.to_rfc3339())
            .bind(discovered.thumbnail_url.as_deref())
            .bind(&now)
            .bind(&now)
            .bind(existing.id)
            .execute(&self.pool)
            .await?;

            return Ok(UpsertVideoOutcome {
                video: self.get_video(existing.id).await?,
                inserted: false,
            });
        }

        let now = now_rfc3339();
        let result = sqlx::query(
            r#"
            INSERT INTO videos (
                channel_id,
                external_id,
                url,
                title,
                description,
                published_at,
                duration_seconds,
                thumbnail_url,
                ingested_at,
                first_seen_at,
                created_at,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(channel_id)
        .bind(&discovered.external_id)
        .bind(&discovered.url)
        .bind(&discovered.title)
        .bind(discovered.description.as_deref())
        .bind(discovered.published_at.to_rfc3339())
        .bind(Option::<i64>::None)
        .bind(discovered.thumbnail_url.as_deref())
        .bind(&now)
        .bind(&now)
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await?;

        let video_id = result.last_insert_rowid();
        self.ensure_video_processing_state(video_id).await?;
        Ok(UpsertVideoOutcome {
            video: self.get_video(video_id).await?,
            inserted: true,
        })
    }

    pub async fn ensure_video_processing_state(&self, video_id: i64) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            INSERT INTO video_processing_state (
                video_id,
                state,
                stage,
                attempt_count,
                updated_at
            )
            VALUES (?, 'pending', 'discovered', 0, ?)
            ON CONFLICT(video_id) DO NOTHING
            "#,
        )
        .bind(video_id)
        .bind(&now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_video_processing_started(
        &self,
        video_id: i64,
        worker_id: &str,
        stage: &str,
    ) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE video_processing_state
            SET
                state = 'processing',
                stage = ?,
                locked_by = ?,
                locked_at = ?,
                started_at = COALESCE(started_at, ?),
                last_error_at = NULL,
                last_error_message = NULL,
                updated_at = ?
            WHERE video_id = ?
            "#,
        )
        .bind(stage)
        .bind(worker_id)
        .bind(&now)
        .bind(&now)
        .bind(&now)
        .bind(video_id)
        .execute(&self.pool)
        .await?;

        sqlx::query("UPDATE videos SET last_error_message = NULL, updated_at = ? WHERE id = ?")
            .bind(&now)
            .bind(video_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_video_stage(&self, video_id: i64, stage: &str) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            "UPDATE video_processing_state SET stage = ?, updated_at = ? WHERE video_id = ?",
        )
        .bind(stage)
        .bind(&now)
        .bind(video_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_video_processing_completed(&self, video_id: i64) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE video_processing_state
            SET
                state = 'completed',
                stage = 'done',
                completed_at = ?,
                next_retry_at = NULL,
                locked_by = NULL,
                locked_at = NULL,
                updated_at = ?
            WHERE video_id = ?
            "#,
        )
        .bind(&now)
        .bind(&now)
        .bind(video_id)
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "UPDATE videos SET last_processed_at = ?, last_error_message = NULL, updated_at = ? WHERE id = ?",
        )
            .bind(&now)
            .bind(&now)
            .bind(video_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_video_processing_retry(
        &self,
        video_id: i64,
        stage: &str,
        error: &str,
        retry_at: DateTime<Utc>,
    ) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE video_processing_state
            SET
                state = 'failed',
                stage = ?,
                attempt_count = attempt_count + 1,
                next_retry_at = ?,
                last_error_at = ?,
                last_error_message = ?,
                locked_by = NULL,
                locked_at = NULL,
                updated_at = ?
            WHERE video_id = ?
            "#,
        )
        .bind(stage)
        .bind(retry_at.to_rfc3339())
        .bind(&now)
        .bind(error)
        .bind(&now)
        .bind(video_id)
        .execute(&self.pool)
        .await?;

        sqlx::query("UPDATE videos SET last_error_message = ?, updated_at = ? WHERE id = ?")
            .bind(error)
            .bind(&now)
            .bind(video_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_video_processing_retry_current(
        &self,
        video_id: i64,
        error: &str,
        retry_at: DateTime<Utc>,
    ) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE video_processing_state
            SET
                state = 'failed',
                attempt_count = attempt_count + 1,
                next_retry_at = ?,
                last_error_at = ?,
                last_error_message = ?,
                locked_by = NULL,
                locked_at = NULL,
                updated_at = ?
            WHERE video_id = ?
            "#,
        )
        .bind(retry_at.to_rfc3339())
        .bind(&now)
        .bind(error)
        .bind(&now)
        .bind(video_id)
        .execute(&self.pool)
        .await?;

        sqlx::query("UPDATE videos SET last_error_message = ?, updated_at = ? WHERE id = ?")
            .bind(error)
            .bind(&now)
            .bind(video_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_video_processing_failed(
        &self,
        video_id: i64,
        stage: &str,
        error: &str,
    ) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE video_processing_state
            SET
                state = 'failed',
                stage = ?,
                last_error_at = ?,
                last_error_message = ?,
                locked_by = NULL,
                locked_at = NULL,
                updated_at = ?
            WHERE video_id = ?
            "#,
        )
        .bind(stage)
        .bind(&now)
        .bind(error)
        .bind(&now)
        .bind(video_id)
        .execute(&self.pool)
        .await?;

        sqlx::query("UPDATE videos SET last_error_message = ?, updated_at = ? WHERE id = ?")
            .bind(error)
            .bind(&now)
            .bind(video_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_video_processing_failed_current(
        &self,
        video_id: i64,
        error: &str,
    ) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE video_processing_state
            SET
                state = 'failed',
                last_error_at = ?,
                last_error_message = ?,
                locked_by = NULL,
                locked_at = NULL,
                updated_at = ?
            WHERE video_id = ?
            "#,
        )
        .bind(&now)
        .bind(error)
        .bind(&now)
        .bind(video_id)
        .execute(&self.pool)
        .await?;

        sqlx::query("UPDATE videos SET last_error_message = ?, updated_at = ? WHERE id = ?")
            .bind(error)
            .bind(&now)
            .bind(video_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn update_video_duration(&self, video_id: i64, duration_seconds: i64) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query("UPDATE videos SET duration_seconds = ?, updated_at = ? WHERE id = ?")
            .bind(duration_seconds)
            .bind(&now)
            .bind(video_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn enqueue_job(
        &self,
        job_type: &str,
        entity_type: &str,
        entity_id: i64,
        priority: i64,
        idempotency_key: &str,
        payload_json: Option<serde_json::Value>,
    ) -> Result<bool> {
        let now = now_rfc3339();
        let result = sqlx::query(
            r#"
            INSERT INTO jobs (
                job_type,
                entity_type,
                entity_id,
                status,
                priority,
                scheduled_at,
                available_at,
                attempt_count,
                max_attempts,
                idempotency_key,
                payload_json,
                created_at,
                updated_at
            )
            VALUES (?, ?, ?, 'queued', ?, ?, ?, 0, 5, ?, ?, ?, ?)
            ON CONFLICT(job_type, idempotency_key) DO NOTHING
            "#,
        )
        .bind(job_type)
        .bind(entity_type)
        .bind(entity_id)
        .bind(priority)
        .bind(&now)
        .bind(&now)
        .bind(idempotency_key)
        .bind(payload_json.map(|payload| payload.to_string()))
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() > 0)
    }

    pub async fn claim_next_job(
        &self,
        worker_id: &str,
        lease_seconds: i64,
    ) -> Result<Option<JobRecord>> {
        let now = now_rfc3339();
        let job = sqlx::query_as::<_, JobRecord>(
            r#"
            SELECT * FROM jobs
            WHERE
                (status = 'queued' AND available_at <= ?)
                OR (status = 'leased' AND lease_expires_at <= ?)
            ORDER BY priority ASC, available_at ASC, id ASC
            LIMIT 1
            "#,
        )
        .bind(&now)
        .bind(&now)
        .fetch_optional(&self.pool)
        .await?;

        let Some(job) = job else {
            return Ok(None);
        };

        let lease_expires_at = (Utc::now() + Duration::seconds(lease_seconds)).to_rfc3339();
        let updated = sqlx::query(
            r#"
            UPDATE jobs
            SET
                status = 'leased',
                leased_at = ?,
                lease_expires_at = ?,
                worker_id = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(&now)
        .bind(&lease_expires_at)
        .bind(worker_id)
        .bind(&now)
        .bind(job.id)
        .execute(&self.pool)
        .await?;

        if updated.rows_affected() == 0 {
            return Ok(None);
        }

        let refreshed = sqlx::query_as::<_, JobRecord>("SELECT * FROM jobs WHERE id = ?")
            .bind(job.id)
            .fetch_one(&self.pool)
            .await?;
        Ok(Some(refreshed))
    }

    pub async fn complete_job(&self, job_id: i64) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE jobs
            SET status = 'done', updated_at = ?, lease_expires_at = NULL
            WHERE id = ?
            "#,
        )
        .bind(&now)
        .bind(job_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn retry_or_dead_letter_job(
        &self,
        job: &JobRecord,
        error: &str,
        base_seconds: i64,
        max_seconds: i64,
    ) -> Result<Option<DateTime<Utc>>> {
        let next_attempt = job.attempt_count + 1;
        let now = Utc::now();
        let now_string = now.to_rfc3339();

        if next_attempt >= job.max_attempts {
            sqlx::query(
                r#"
                UPDATE jobs
                SET
                    status = 'dead_letter',
                    attempt_count = ?,
                    last_error_message = ?,
                    updated_at = ?,
                    lease_expires_at = NULL
                WHERE id = ?
                "#,
            )
            .bind(next_attempt)
            .bind(error)
            .bind(&now_string)
            .bind(job.id)
            .execute(&self.pool)
            .await?;

            return Ok(None);
        }

        let backoff = compute_backoff_seconds(base_seconds, max_seconds, next_attempt);
        let retry_at = now + Duration::seconds(backoff);
        sqlx::query(
            r#"
            UPDATE jobs
            SET
                status = 'queued',
                attempt_count = ?,
                available_at = ?,
                last_error_message = ?,
                updated_at = ?,
                lease_expires_at = NULL
            WHERE id = ?
            "#,
        )
        .bind(next_attempt)
        .bind(retry_at.to_rfc3339())
        .bind(error)
        .bind(&now_string)
        .bind(job.id)
        .execute(&self.pool)
        .await?;

        Ok(Some(retry_at))
    }

    pub async fn dead_letter_job(&self, job: &JobRecord, error: &str) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE jobs
            SET
                status = 'dead_letter',
                attempt_count = attempt_count + 1,
                last_error_message = ?,
                updated_at = ?,
                lease_expires_at = NULL
            WHERE id = ?
            "#,
        )
        .bind(error)
        .bind(&now)
        .bind(job.id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_video(&self, video_id: i64) -> Result<VideoRecord> {
        sqlx::query_as::<_, VideoRecord>("SELECT * FROM videos WHERE id = ?")
            .bind(video_id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("video `{video_id}`")))
    }

    pub async fn get_channel(&self, channel_id: i64) -> Result<ChannelRecord> {
        sqlx::query_as::<_, ChannelRecord>("SELECT * FROM channels WHERE id = ?")
            .bind(channel_id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("channel `{channel_id}`")))
    }

    pub async fn get_channel_by_source(
        &self,
        source_kind: &str,
        external_id: &str,
    ) -> Result<ChannelRecord> {
        sqlx::query_as::<_, ChannelRecord>(
            "SELECT * FROM channels WHERE source_kind = ? AND external_id = ?",
        )
        .bind(source_kind)
        .bind(external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("channel `{source_kind}:{external_id}`")))
    }

    pub async fn get_video_status_summary(&self, video_id: i64) -> Result<VideoStatusSummary> {
        sqlx::query_as::<_, VideoStatusSummary>(
            r#"
            SELECT
                v.id AS video_id,
                v.external_id,
                v.url,
                v.title,
                v.duration_seconds,
                s.state AS processing_state,
                s.stage AS processing_stage,
                s.started_at,
                s.completed_at,
                v.last_processed_at,
                v.last_error_message AS video_error_message,
                s.last_error_message AS processing_error_message,
                COALESCE(fc.frame_candidate_count, 0) AS frame_candidate_count,
                COALESCE(oo.ocr_observation_count, 0) AS ocr_observation_count,
                COALESCE(dc.detected_code_count, 0) AS detected_code_count,
                COALESCE(nn.notification_count, 0) AS notification_count
            FROM videos v
            LEFT JOIN video_processing_state s
                ON s.video_id = v.id
            LEFT JOIN (
                SELECT video_id, COUNT(*) AS frame_candidate_count
                FROM frame_candidates
                GROUP BY video_id
            ) fc
                ON fc.video_id = v.id
            LEFT JOIN (
                SELECT fc.video_id, COUNT(*) AS ocr_observation_count
                FROM ocr_observations o
                INNER JOIN frame_candidates fc ON fc.id = o.candidate_id
                GROUP BY fc.video_id
            ) oo
                ON oo.video_id = v.id
            LEFT JOIN (
                SELECT video_id, COUNT(*) AS detected_code_count
                FROM detected_codes
                GROUP BY video_id
            ) dc
                ON dc.video_id = v.id
            LEFT JOIN (
                SELECT d.video_id, COUNT(*) AS notification_count
                FROM notifications n
                INNER JOIN detected_codes d ON d.id = n.detected_code_id
                GROUP BY d.video_id
            ) nn
                ON nn.video_id = v.id
            WHERE v.id = ?
            "#,
        )
        .bind(video_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("video `{video_id}`")))
    }

    pub async fn get_latest_video_status_by_external_id(
        &self,
        external_id: &str,
    ) -> Result<VideoStatusSummary> {
        sqlx::query_as::<_, VideoStatusSummary>(
            r#"
            SELECT
                v.id AS video_id,
                v.external_id,
                v.url,
                v.title,
                v.duration_seconds,
                s.state AS processing_state,
                s.stage AS processing_stage,
                s.started_at,
                s.completed_at,
                v.last_processed_at,
                v.last_error_message AS video_error_message,
                s.last_error_message AS processing_error_message,
                COALESCE(fc.frame_candidate_count, 0) AS frame_candidate_count,
                COALESCE(oo.ocr_observation_count, 0) AS ocr_observation_count,
                COALESCE(dc.detected_code_count, 0) AS detected_code_count,
                COALESCE(nn.notification_count, 0) AS notification_count
            FROM videos v
            LEFT JOIN video_processing_state s
                ON s.video_id = v.id
            LEFT JOIN (
                SELECT video_id, COUNT(*) AS frame_candidate_count
                FROM frame_candidates
                GROUP BY video_id
            ) fc
                ON fc.video_id = v.id
            LEFT JOIN (
                SELECT fc.video_id, COUNT(*) AS ocr_observation_count
                FROM ocr_observations o
                INNER JOIN frame_candidates fc ON fc.id = o.candidate_id
                GROUP BY fc.video_id
            ) oo
                ON oo.video_id = v.id
            LEFT JOIN (
                SELECT video_id, COUNT(*) AS detected_code_count
                FROM detected_codes
                GROUP BY video_id
            ) dc
                ON dc.video_id = v.id
            LEFT JOIN (
                SELECT d.video_id, COUNT(*) AS notification_count
                FROM notifications n
                INNER JOIN detected_codes d ON d.id = n.detected_code_id
                GROUP BY d.video_id
            ) nn
                ON nn.video_id = v.id
            WHERE v.external_id = ?
            ORDER BY v.id DESC
            LIMIT 1
            "#,
        )
        .bind(external_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("video external_id `{external_id}`")))
    }

    pub async fn list_detected_codes_for_video(
        &self,
        video_id: i64,
        limit: i64,
    ) -> Result<Vec<DetectedCodeSummary>> {
        sqlx::query_as::<_, DetectedCodeSummary>(
            r#"
            SELECT
                id,
                normalized_code,
                confidence_score,
                status,
                first_seen_ms,
                last_seen_ms
            FROM detected_codes
            WHERE video_id = ?
            ORDER BY confidence_score DESC, id DESC
            LIMIT ?
            "#,
        )
        .bind(video_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn insert_frame_candidate(
        &self,
        video_id: i64,
        pass_kind: &str,
        timestamp_ms: i64,
        frame_path: &Path,
        selection_reason: &str,
    ) -> Result<i64> {
        if let Some(existing_id) = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM frame_candidates WHERE video_id = ? AND pass_kind = ? AND timestamp_ms = ?",
        )
        .bind(video_id)
        .bind(pass_kind)
        .bind(timestamp_ms)
        .fetch_optional(&self.pool)
        .await?
        {
            return Ok(existing_id);
        }

        let now = now_rfc3339();
        let result = sqlx::query(
            r#"
            INSERT INTO frame_candidates (
                video_id,
                pass_kind,
                timestamp_ms,
                frame_path,
                frame_hash,
                selection_reason,
                ocr_requested,
                created_at
            )
            VALUES (?, ?, ?, ?, NULL, ?, 1, ?)
            "#,
        )
        .bind(video_id)
        .bind(pass_kind)
        .bind(timestamp_ms)
        .bind(frame_path.to_string_lossy().to_string())
        .bind(selection_reason)
        .bind(&now)
        .execute(&self.pool)
        .await?;
        Ok(result.last_insert_rowid())
    }

    pub async fn mark_frame_ocr_completed(&self, candidate_id: i64) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query("UPDATE frame_candidates SET ocr_completed_at = ? WHERE id = ?")
            .bind(&now)
            .bind(candidate_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn insert_ocr_observation(
        &self,
        candidate_id: i64,
        engine: &str,
        variant: &str,
        raw_text: &str,
        normalized_text: &str,
        mean_confidence: f64,
        token_count: usize,
    ) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            INSERT INTO ocr_observations (
                candidate_id,
                engine,
                variant,
                raw_text,
                normalized_text,
                mean_confidence,
                token_count,
                created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(candidate_id)
        .bind(engine)
        .bind(variant)
        .bind(raw_text)
        .bind(normalized_text)
        .bind(mean_confidence)
        .bind(token_count as i64)
        .bind(&now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn upsert_detected_code(
        &self,
        video_id: i64,
        candidate_id: i64,
        raw_code: &str,
        normalized_code: &str,
        dedupe_code: &str,
        code_family: &str,
        matched_pattern: &str,
        confidence_score: f64,
        occurrence_count: usize,
        first_seen_ms: i64,
        last_seen_ms: i64,
        time_bucket: i64,
        status: &str,
        evidence_json: serde_json::Value,
    ) -> Result<i64> {
        if let Some(existing_id) = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM detected_codes WHERE video_id = ? AND normalized_code = ? AND time_bucket = ?",
        )
        .bind(video_id)
        .bind(normalized_code)
        .bind(time_bucket)
        .fetch_optional(&self.pool)
        .await?
        {
            let now = now_rfc3339();
            sqlx::query(
                r#"
                UPDATE detected_codes
                SET
                    candidate_id = ?,
                    raw_code = ?,
                    dedupe_code = ?,
                    code_family = ?,
                    matched_pattern = ?,
                    confidence_score = MAX(confidence_score, ?),
                    occurrence_count = MAX(occurrence_count, ?),
                    first_seen_ms = MIN(first_seen_ms, ?),
                    last_seen_ms = MAX(last_seen_ms, ?),
                    status = CASE
                        WHEN status = 'confirmed' OR ? = 'confirmed' THEN 'confirmed'
                        ELSE status
                    END,
                    evidence_json = ?,
                    updated_at = ?
                WHERE id = ?
                "#,
            )
            .bind(candidate_id)
            .bind(raw_code)
            .bind(dedupe_code)
            .bind(code_family)
            .bind(matched_pattern)
            .bind(confidence_score)
            .bind(occurrence_count as i64)
            .bind(first_seen_ms)
            .bind(last_seen_ms)
            .bind(status)
            .bind(evidence_json.to_string())
            .bind(&now)
            .bind(existing_id)
            .execute(&self.pool)
            .await?;
            return Ok(existing_id);
        }

        let now = now_rfc3339();
        let result = sqlx::query(
            r#"
            INSERT INTO detected_codes (
                video_id,
                candidate_id,
                raw_code,
                normalized_code,
                dedupe_code,
                code_family,
                matched_pattern,
                confidence_score,
                occurrence_count,
                first_seen_ms,
                last_seen_ms,
                time_bucket,
                status,
                evidence_json,
                created_at,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(video_id)
        .bind(candidate_id)
        .bind(raw_code)
        .bind(normalized_code)
        .bind(dedupe_code)
        .bind(code_family)
        .bind(matched_pattern)
        .bind(confidence_score)
        .bind(occurrence_count as i64)
        .bind(first_seen_ms)
        .bind(last_seen_ms)
        .bind(time_bucket)
        .bind(status)
        .bind(evidence_json.to_string())
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await?;
        Ok(result.last_insert_rowid())
    }

    pub async fn queue_notification(
        &self,
        detected_code_id: i64,
        dedupe_key: &str,
    ) -> Result<Option<i64>> {
        if let Some(existing_id) = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM notifications WHERE channel = 'discord_webhook' AND dedupe_key = ?",
        )
        .bind(dedupe_key)
        .fetch_optional(&self.pool)
        .await?
        {
            return Ok(Some(existing_id));
        }

        let now = now_rfc3339();
        let result = sqlx::query(
            r#"
            INSERT INTO notifications (
                detected_code_id,
                channel,
                dedupe_key,
                status,
                attempt_count,
                payload_json,
                created_at,
                updated_at
            )
            VALUES (?, 'discord_webhook', ?, 'pending', 0, ?, ?, ?)
            "#,
        )
        .bind(detected_code_id)
        .bind(dedupe_key)
        .bind(json!({ "reason": "detection_confirmed" }).to_string())
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await?;

        Ok(Some(result.last_insert_rowid()))
    }

    pub async fn get_notification(&self, notification_id: i64) -> Result<NotificationRecord> {
        sqlx::query_as::<_, NotificationRecord>("SELECT * FROM notifications WHERE id = ?")
            .bind(notification_id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| AppError::NotFound(format!("notification `{notification_id}`")))
    }

    pub async fn load_notification_context(
        &self,
        notification_id: i64,
    ) -> Result<NotificationContext> {
        sqlx::query_as::<_, NotificationContext>(
            r#"
            SELECT
                n.id AS notification_id,
                d.id AS detection_id,
                c.label AS channel_name,
                v.title AS video_title,
                v.url AS video_url,
                d.normalized_code AS code,
                d.confidence_score AS confidence_score,
                d.matched_pattern AS pattern,
                d.first_seen_ms AS first_seen_ms,
                d.last_seen_ms AS last_seen_ms,
                d.occurrence_count AS occurrence_count
            FROM notifications n
            INNER JOIN detected_codes d ON d.id = n.detected_code_id
            INNER JOIN videos v ON v.id = d.video_id
            INNER JOIN channels c ON c.id = v.channel_id
            WHERE n.id = ?
            "#,
        )
        .bind(notification_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("notification context `{notification_id}`")))
    }

    pub async fn mark_notification_sent(
        &self,
        notification_id: i64,
        status_code: u16,
        body: &str,
    ) -> Result<()> {
        let now = now_rfc3339();
        sqlx::query(
            r#"
            UPDATE notifications
            SET
                status = 'sent',
                attempt_count = attempt_count + 1,
                last_attempt_at = ?,
                response_code = ?,
                response_body = ?,
                sent_at = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(&now)
        .bind(status_code as i64)
        .bind(body)
        .bind(&now)
        .bind(&now)
        .bind(notification_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_notification_retry(
        &self,
        notification_id: i64,
        response_body: &str,
        retry_at: Option<DateTime<Utc>>,
        dead_letter: bool,
    ) -> Result<()> {
        let now = now_rfc3339();
        let status = if dead_letter { "failed" } else { "pending" };
        sqlx::query(
            r#"
            UPDATE notifications
            SET
                status = ?,
                attempt_count = attempt_count + 1,
                last_attempt_at = ?,
                next_retry_at = ?,
                response_body = ?,
                updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(status)
        .bind(&now)
        .bind(retry_at.map(|value| value.to_rfc3339()))
        .bind(response_body)
        .bind(&now)
        .bind(notification_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

fn now_rfc3339() -> String {
    Utc::now().to_rfc3339()
}

fn bool_to_i64(value: bool) -> i64 {
    if value { 1 } else { 0 }
}

fn compute_backoff_seconds(base_seconds: i64, max_seconds: i64, attempt: i64) -> i64 {
    let exponent = attempt.saturating_sub(1) as u32;
    let multiplier = 2_i64.saturating_pow(exponent);
    (base_seconds.saturating_mul(multiplier)).clamp(base_seconds, max_seconds)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use chrono::Utc;
    use serde_json::json;
    use tempfile::tempdir;

    use crate::{config::DatabaseConfig, domain::DiscoveredVideo};

    use super::SqliteStore;

    #[tokio::test]
    async fn backoff_is_capped() {
        assert_eq!(super::compute_backoff_seconds(5, 30, 1), 5);
        assert_eq!(super::compute_backoff_seconds(5, 30, 2), 10);
        assert_eq!(super::compute_backoff_seconds(5, 30, 4), 30);
    }

    #[tokio::test]
    async fn store_runs_migrations() {
        let temp = tempdir().unwrap();
        let database = DatabaseConfig {
            path: temp.path().join("test.sqlite"),
        };
        let store = SqliteStore::new(&database).await.unwrap();
        store.migrate().await.unwrap();
        store.ping().await.unwrap();
    }

    #[tokio::test]
    async fn video_status_summary_tracks_counts_and_clears_old_errors() {
        let temp = tempdir().unwrap();
        let database = DatabaseConfig {
            path: temp.path().join("test.sqlite"),
        };
        let store = SqliteStore::new(&database).await.unwrap();
        store.migrate().await.unwrap();

        let channel = store.ensure_manual_channel("Manual URL").await.unwrap();
        let video = store
            .upsert_video(
                channel.id,
                &DiscoveredVideo {
                    external_id: "jtKZyGsWsUI".to_string(),
                    url: "https://www.youtube.com/watch?v=jtKZyGsWsUI".to_string(),
                    title: "jtKZyGsWsUI".to_string(),
                    description: Some("manual URL submission".to_string()),
                    published_at: Utc::now(),
                    thumbnail_url: None,
                },
            )
            .await
            .unwrap()
            .video;

        store
            .mark_video_processing_started(video.id, "worker-a", "download_ready")
            .await
            .unwrap();
        store.mark_video_stage(video.id, "ocr").await.unwrap();
        store
            .mark_video_processing_failed_current(video.id, "ocr engine crashed")
            .await
            .unwrap();

        let failed = store.get_video_status_summary(video.id).await.unwrap();
        assert_eq!(failed.processing_state.as_deref(), Some("failed"));
        assert_eq!(
            failed.processing_error_message.as_deref(),
            Some("ocr engine crashed")
        );
        assert_eq!(
            failed.video_error_message.as_deref(),
            Some("ocr engine crashed")
        );

        store
            .mark_video_processing_started(video.id, "worker-b", "download_ready")
            .await
            .unwrap();

        let candidate_id = store
            .insert_frame_candidate(
                video.id,
                "baseline",
                1000,
                Path::new("/tmp/frame_000001.jpg"),
                "uniform_sample",
            )
            .await
            .unwrap();
        store
            .insert_ocr_observation(
                candidate_id,
                "ocrs",
                "full",
                "YDQCJ-67USQ-RUSFZ-O2EN9",
                "YDQCJ-67USQ-RUSFZ-O2EN9",
                92.0,
                1,
            )
            .await
            .unwrap();
        store.mark_frame_ocr_completed(candidate_id).await.unwrap();

        let detection_id = store
            .upsert_detected_code(
                video.id,
                candidate_id,
                "YDQCJ-67USQ-RUSFZ-O2EN9",
                "YDQCJ-67USQ-RUSFZ-O2EN9",
                "YDQCJ67USQRUSFZO2EN9",
                "segmented_code_5x4",
                "segmented_code_5x4",
                93.0,
                1,
                1000,
                1000,
                0,
                "confirmed",
                json!({"source":"test"}),
            )
            .await
            .unwrap();
        store
            .queue_notification(detection_id, "discord:test")
            .await
            .unwrap();
        store
            .mark_video_processing_completed(video.id)
            .await
            .unwrap();

        let summary = store.get_video_status_summary(video.id).await.unwrap();
        assert_eq!(summary.processing_state.as_deref(), Some("completed"));
        assert_eq!(summary.processing_stage.as_deref(), Some("done"));
        assert_eq!(summary.frame_candidate_count, 1);
        assert_eq!(summary.ocr_observation_count, 1);
        assert_eq!(summary.detected_code_count, 1);
        assert_eq!(summary.notification_count, 1);
        assert_eq!(summary.processing_error_message, None);
        assert_eq!(summary.video_error_message, None);

        let codes = store
            .list_detected_codes_for_video(video.id, 10)
            .await
            .unwrap();
        assert_eq!(codes.len(), 1);
        assert_eq!(codes[0].normalized_code, "YDQCJ-67USQ-RUSFZ-O2EN9");
    }
}
