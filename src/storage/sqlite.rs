use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, Duration, Utc};
use sqlx::{Row, SqlitePool, sqlite::SqlitePoolOptions};

use crate::{
    config::ChannelConfig,
    domain::{
        CodeDetection, DetectionCluster, JobState, MonitoredChannel, NotificationRecord,
        OcrCandidate, ProcessingJob, StoredVideo, SuspiciousWindow, VideoState,
    },
};

#[derive(Clone)]
pub struct SqliteStore {
    pool: SqlitePool,
}

impl SqliteStore {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await
            .with_context(|| format!("failed to connect to database {database_url}"))?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("failed to run database migrations")?;

        Ok(Self { pool })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn sync_channels(&self, channels: &[ChannelConfig]) -> Result<()> {
        let now = Utc::now();
        for channel in channels {
            sqlx::query(
                r#"
                INSERT INTO channels (source_kind, external_id, label, active, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(source_kind, external_id)
                DO UPDATE SET
                    label = excluded.label,
                    active = excluded.active,
                    updated_at = excluded.updated_at
                "#,
            )
            .bind(&channel.source_kind)
            .bind(&channel.external_id)
            .bind(&channel.label)
            .bind(if channel.active { 1 } else { 0 })
            .bind(now)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    pub async fn list_active_channels(&self) -> Result<Vec<MonitoredChannel>> {
        let rows = sqlx::query(
            r#"
            SELECT id, source_kind, external_id, label, active, last_polled_at, last_seen_published_at
            FROM channels
            WHERE active = 1
            ORDER BY id
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter().map(Self::row_to_channel).collect()
    }

    pub async fn mark_channel_polled(
        &self,
        channel_id: i64,
        last_seen_published_at: Option<DateTime<Utc>>,
    ) -> Result<()> {
        sqlx::query(
            r#"
            UPDATE channels
            SET last_polled_at = ?, last_seen_published_at = ?, updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(Utc::now())
        .bind(last_seen_published_at)
        .bind(Utc::now())
        .bind(channel_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn insert_discovered_video(
        &self,
        channel: &MonitoredChannel,
        discovered: &crate::domain::DiscoveredVideo,
    ) -> Result<Option<StoredVideo>> {
        let existing = sqlx::query("SELECT id FROM videos WHERE channel_id = ? AND external_video_id = ?")
            .bind(channel.id)
            .bind(&discovered.external_video_id)
            .fetch_optional(&self.pool)
            .await?;

        let now = Utc::now();

        if existing.is_some() {
            sqlx::query(
                r#"
                UPDATE videos
                SET title = ?, url = ?, description = COALESCE(?, description), published_at = COALESCE(?, published_at), updated_at = ?
                WHERE channel_id = ? AND external_video_id = ?
                "#,
            )
            .bind(&discovered.title)
            .bind(&discovered.url)
            .bind(&discovered.description)
            .bind(discovered.published_at)
            .bind(now)
            .bind(channel.id)
            .bind(&discovered.external_video_id)
            .execute(&self.pool)
            .await?;
            return Ok(None);
        }

        let result = sqlx::query(
            r#"
            INSERT INTO videos (
                channel_id, external_video_id, title, url, description, published_at,
                discovered_at, state, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(channel.id)
        .bind(&discovered.external_video_id)
        .bind(&discovered.title)
        .bind(&discovered.url)
        .bind(&discovered.description)
        .bind(discovered.published_at)
        .bind(now)
        .bind(VideoState::Discovered.as_str())
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;

        let video_id = result.last_insert_rowid();
        self.enqueue_video_job(video_id).await?;
        let video = self
            .get_video(video_id)
            .await?
            .ok_or_else(|| anyhow!("inserted video disappeared from storage"))?;
        Ok(Some(video))
    }

    pub async fn enqueue_video_job(&self, video_id: i64) -> Result<()> {
        let now = Utc::now();
        sqlx::query(
            r#"
            INSERT OR IGNORE INTO jobs (
                job_type, video_id, state, attempt_count, max_attempts, created_at, updated_at
            )
            VALUES ('process_video', ?, ?, 0, 5, ?, ?)
            "#,
        )
        .bind(video_id)
        .bind(JobState::Pending.as_str())
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;

        sqlx::query("UPDATE videos SET state = ?, updated_at = ? WHERE id = ?")
            .bind(VideoState::Queued.as_str())
            .bind(now)
            .bind(video_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn reprocess_video(&self, video_id: i64) -> Result<()> {
        self.enqueue_video_job(video_id).await
    }

    pub async fn claim_pending_jobs(&self, limit: usize) -> Result<Vec<ProcessingJob>> {
        let now = Utc::now();
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(
            r#"
            SELECT id, video_id, attempt_count, max_attempts
            FROM jobs
            WHERE job_type = 'process_video'
              AND (
                    state = 'pending'
                 OR (state = 'retryable' AND (not_before_at IS NULL OR not_before_at <= ?))
              )
            ORDER BY created_at
            LIMIT ?
            "#,
        )
        .bind(now)
        .bind(limit as i64)
        .fetch_all(&mut *tx)
        .await?;

        let mut jobs = Vec::with_capacity(rows.len());
        for row in rows {
            let id = row.get::<i64, _>("id");
            let video_id = row.get::<i64, _>("video_id");
            let attempt_count = row.get::<i32, _>("attempt_count") + 1;
            let max_attempts = row.get::<i32, _>("max_attempts");

            sqlx::query(
                "UPDATE jobs SET state = ?, attempt_count = ?, locked_at = ?, updated_at = ? WHERE id = ?",
            )
            .bind(JobState::Running.as_str())
            .bind(attempt_count)
            .bind(now)
            .bind(now)
            .bind(id)
            .execute(&mut *tx)
            .await?;

            sqlx::query("UPDATE videos SET state = ?, updated_at = ? WHERE id = ?")
                .bind(VideoState::Processing.as_str())
                .bind(now)
                .bind(video_id)
                .execute(&mut *tx)
                .await?;

            jobs.push(ProcessingJob {
                id,
                video_id,
                attempt_count,
                max_attempts,
            });
        }

        tx.commit().await?;
        Ok(jobs)
    }

    pub async fn get_video(&self, video_id: i64) -> Result<Option<StoredVideo>> {
        let row = sqlx::query(
            r#"
            SELECT
                v.id,
                v.channel_id,
                c.label AS channel_label,
                v.external_video_id,
                v.title,
                v.url,
                v.published_at,
                v.discovered_at,
                v.duration_seconds,
                v.state,
                v.last_error
            FROM videos v
            JOIN channels c ON c.id = v.channel_id
            WHERE v.id = ?
            "#,
        )
        .bind(video_id)
        .fetch_optional(&self.pool)
        .await?;

        row.map(Self::row_to_video).transpose()
    }

    pub async fn record_video_duration(&self, video_id: i64, duration_seconds: f64) -> Result<()> {
        sqlx::query("UPDATE videos SET duration_seconds = ?, updated_at = ? WHERE id = ?")
            .bind(duration_seconds)
            .bind(Utc::now())
            .bind(video_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn record_candidate(&self, video_id: i64, candidate: &OcrCandidate) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO ocr_candidates (
                video_id, timestamp_ms, pass_name, raw_text, normalized_text, avg_confidence
            )
            VALUES (?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(video_id)
        .bind(candidate.timestamp_ms)
        .bind(candidate.pass.as_str())
        .bind(&candidate.raw_text)
        .bind(&candidate.normalized_text)
        .bind(candidate.avg_confidence)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn upsert_detection(
        &self,
        video_id: i64,
        cluster: &DetectionCluster,
        dedupe_bucket_ms: i64,
    ) -> Result<(CodeDetection, bool)> {
        let time_bucket_ms = bucket_timestamp(cluster.approx_timestamp_ms, dedupe_bucket_ms);
        let result = sqlx::query(
            r#"
            INSERT OR IGNORE INTO detections (
                video_id, normalized_code, raw_code, pattern_name, approx_timestamp_ms, time_bucket_ms, score
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(video_id)
        .bind(&cluster.normalized_code)
        .bind(&cluster.raw_code)
        .bind(&cluster.pattern_name)
        .bind(cluster.approx_timestamp_ms)
        .bind(time_bucket_ms)
        .bind(cluster.score)
        .execute(&self.pool)
        .await?;

        let row = sqlx::query(
            r#"
            SELECT id, video_id, normalized_code, raw_code, pattern_name, approx_timestamp_ms, time_bucket_ms, score
            FROM detections
            WHERE video_id = ? AND normalized_code = ? AND time_bucket_ms = ?
            "#,
        )
        .bind(video_id)
        .bind(&cluster.normalized_code)
        .bind(time_bucket_ms)
        .fetch_one(&self.pool)
        .await?;

        Ok((
            CodeDetection {
                id: row.get("id"),
                video_id: row.get("video_id"),
                normalized_code: row.get("normalized_code"),
                raw_code: row.get("raw_code"),
                pattern_name: row.get("pattern_name"),
                approx_timestamp_ms: row.get("approx_timestamp_ms"),
                time_bucket_ms: row.get("time_bucket_ms"),
                score: row.get("score"),
            },
            result.rows_affected() > 0,
        ))
    }

    pub async fn prepare_notification(
        &self,
        detection_id: i64,
        channel: &str,
        destination: &str,
    ) -> Result<Option<NotificationRecord>> {
        let now = Utc::now();
        let result = sqlx::query(
            r#"
            INSERT OR IGNORE INTO notifications (
                detection_id, channel, destination, state, created_at, updated_at
            )
            VALUES (?, ?, ?, 'pending', ?, ?)
            "#,
        )
        .bind(detection_id)
        .bind(channel)
        .bind(destination)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;

        if result.rows_affected() == 0 {
            return Ok(None);
        }

        let row = sqlx::query(
            "SELECT id, detection_id FROM notifications WHERE detection_id = ? AND channel = ? AND destination = ?",
        )
        .bind(detection_id)
        .bind(channel)
        .bind(destination)
        .fetch_one(&self.pool)
        .await?;

        Ok(Some(NotificationRecord {
            id: row.get("id"),
            detection_id: row.get("detection_id"),
        }))
    }

    pub async fn mark_notification_sent(&self, notification_id: i64) -> Result<()> {
        sqlx::query(
            "UPDATE notifications SET state = 'sent', sent_at = ?, updated_at = ? WHERE id = ?",
        )
        .bind(Utc::now())
        .bind(Utc::now())
        .bind(notification_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_notification_failed(
        &self,
        notification_id: i64,
        error_message: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE notifications SET state = 'failed', error_message = ?, updated_at = ? WHERE id = ?",
        )
        .bind(error_message)
        .bind(Utc::now())
        .bind(notification_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_job_succeeded(&self, job_id: i64, video_id: i64) -> Result<()> {
        let now = Utc::now();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "UPDATE jobs SET state = ?, finished_at = ?, updated_at = ?, last_error = NULL WHERE id = ?",
        )
        .bind(JobState::Succeeded.as_str())
        .bind(now)
        .bind(now)
        .bind(job_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE videos SET state = ?, last_error = NULL, last_processed_at = ?, updated_at = ? WHERE id = ?",
        )
        .bind(VideoState::Completed.as_str())
        .bind(now)
        .bind(now)
        .bind(video_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn mark_job_retryable(
        &self,
        job_id: i64,
        video_id: i64,
        error_message: &str,
        backoff_secs: u64,
    ) -> Result<()> {
        let now = Utc::now();
        let retry_at = now + Duration::seconds(backoff_secs as i64);
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            r#"
            UPDATE jobs
            SET state = ?, last_error = ?, not_before_at = ?, locked_at = NULL, updated_at = ?
            WHERE id = ?
            "#,
        )
        .bind(JobState::Retryable.as_str())
        .bind(error_message)
        .bind(retry_at)
        .bind(now)
        .bind(job_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE videos SET state = ?, last_error = ?, updated_at = ? WHERE id = ?")
            .bind(VideoState::Queued.as_str())
            .bind(error_message)
            .bind(now)
            .bind(video_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn mark_job_failed(
        &self,
        job_id: i64,
        video_id: i64,
        error_message: &str,
    ) -> Result<()> {
        let now = Utc::now();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "UPDATE jobs SET state = ?, last_error = ?, finished_at = ?, updated_at = ? WHERE id = ?",
        )
        .bind(JobState::Failed.as_str())
        .bind(error_message)
        .bind(now)
        .bind(now)
        .bind(job_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE videos SET state = ?, last_error = ?, updated_at = ? WHERE id = ?")
            .bind(VideoState::Failed.as_str())
            .bind(error_message)
            .bind(now)
            .bind(video_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn pending_job_count(&self) -> Result<i64> {
        let row = sqlx::query(
            "SELECT COUNT(*) AS count FROM jobs WHERE state IN ('pending', 'retryable', 'running')",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get("count"))
    }

    fn row_to_channel(row: sqlx::sqlite::SqliteRow) -> Result<MonitoredChannel> {
        Ok(MonitoredChannel {
            id: row.get("id"),
            source_kind: row.get("source_kind"),
            external_id: row.get("external_id"),
            label: row.get("label"),
            active: row.get::<i64, _>("active") == 1,
            last_polled_at: row.get("last_polled_at"),
            last_seen_published_at: row.get("last_seen_published_at"),
        })
    }

    fn row_to_video(row: sqlx::sqlite::SqliteRow) -> Result<StoredVideo> {
        Ok(StoredVideo {
            id: row.get("id"),
            channel_id: row.get("channel_id"),
            channel_label: row.get("channel_label"),
            external_video_id: row.get("external_video_id"),
            title: row.get("title"),
            url: row.get("url"),
            published_at: row.get("published_at"),
            discovered_at: row.get("discovered_at"),
            duration_seconds: row.get("duration_seconds"),
            state: VideoState::parse(row.get::<String, _>("state").as_str()),
            last_error: row.get("last_error"),
        })
    }
}

fn bucket_timestamp(timestamp_ms: i64, bucket_ms: i64) -> i64 {
    if bucket_ms <= 0 {
        return timestamp_ms;
    }
    (timestamp_ms / bucket_ms) * bucket_ms
}

#[cfg(test)]
mod tests {
    use super::bucket_timestamp;

    #[test]
    fn bucket_timestamp_rounds_down() {
        assert_eq!(bucket_timestamp(12_345, 1_000), 12_000);
        assert_eq!(bucket_timestamp(999, 1_000), 0);
        assert_eq!(bucket_timestamp(555, 0), 555);
    }
}
