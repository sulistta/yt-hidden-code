use std::time::Duration;

use chrono::Utc;
use tracing::info;
use uuid::Uuid;

use crate::{
    Result,
    adapters::{
        discord::DiscordWebhookSender,
        ocr::LocalOcrEngine,
        storage::SqliteStore,
        tools::ToolManager,
        video::{FfmpegFrameExtractor, HybridVideoAssetResolver},
        youtube::{YoutubeFeedDiscovery, extract_video_id_from_url},
    },
    config::AppConfig,
    domain::{DetectedCodeSummary, DetectionValidator, VideoStatusSummary},
    error::AppError,
    use_cases::{ingest, jobs, process_video},
};

#[derive(Debug, Clone)]
pub struct App {
    config: AppConfig,
    store: SqliteStore,
    tools: ToolManager,
    discovery: YoutubeFeedDiscovery,
    resolver: HybridVideoAssetResolver,
    extractor: FfmpegFrameExtractor,
    ocr: LocalOcrEngine,
    notifier: DiscordWebhookSender,
    validator: DetectionValidator,
    worker_id: String,
}

impl App {
    pub async fn bootstrap() -> Result<Self> {
        let config = AppConfig::load()?;
        config.init_logging();

        let store = SqliteStore::new(&config.database).await?;
        if config.service.auto_migrate {
            store.migrate().await?;
        }

        let tools = ToolManager::new(&config.tools)?;
        let discovery = YoutubeFeedDiscovery::new(&config.ingest)?;
        let resolver = HybridVideoAssetResolver::new(&config.ingest, &config.tools);
        let extractor = FfmpegFrameExtractor::new(&config.pipeline);
        let ocr = LocalOcrEngine::new(&config.ocr)?;
        let notifier = DiscordWebhookSender::new(&config.discord)?;
        let validator = DetectionValidator::from_config(&config.ocr)?;
        let worker_id = format!("worker-{}", Uuid::new_v4());

        Ok(Self {
            config,
            store,
            tools,
            discovery,
            resolver,
            extractor,
            ocr,
            notifier,
            validator,
            worker_id,
        })
    }

    pub async fn migrate(&self) -> Result<()> {
        self.store.migrate().await
    }

    pub async fn fetch_models(&self) -> Result<()> {
        self.ocr.fetch_models().await?;
        println!(
            "models ready at {}",
            self.config.ocr.model_dir.to_string_lossy()
        );
        Ok(())
    }

    pub async fn fetch_tools(&self) -> Result<()> {
        let ytdlp_path = self.tools.fetch_ytdlp().await?;
        println!("local yt-dlp ready at {}", ytdlp_path.to_string_lossy());
        Ok(())
    }

    pub async fn doctor(&self) -> Result<()> {
        self.store.ping().await?;
        for binary in [
            self.config.pipeline.ffmpeg_bin.as_str(),
            self.config.pipeline.ffprobe_bin.as_str(),
        ] {
            which::which(binary).map_err(|error| {
                AppError::InvalidConfig(format!("required binary `{binary}` not found: {error}"))
            })?;
        }

        let missing_models = self.ocr.missing_models();
        if !missing_models.is_empty() {
            return Err(AppError::InvalidConfig(format!(
                "OCR models missing: {}. Run `cargo run -- models fetch`",
                missing_models
                    .iter()
                    .map(|path| path.to_string_lossy().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }

        if self.config.discord.enabled && self.config.discord.webhook_url.trim().is_empty() {
            return Err(AppError::InvalidConfig(
                "discord.enabled=true but discord.webhook_url is empty".to_string(),
            ));
        }

        if self.config.tools.prefer_local_ytdlp && !self.tools.has_ytdlp() {
            println!(
                "warning: local yt-dlp not found at {}. Run `cargo run -- tools fetch` for more reliable YouTube downloads.",
                self.config.tools.ytdlp_path.to_string_lossy()
            );
        }

        if let Some(cookies_path) = self.config.tools.ytdlp_cookies()
            && !cookies_path.exists()
        {
            println!(
                "warning: yt-dlp cookies file not found at {}. Add it there or override tools.ytdlp_cookies_path if YouTube blocks direct downloads.",
                cookies_path.to_string_lossy()
            );
        }

        println!("doctor ok");
        Ok(())
    }

    pub async fn ingest_once(&self) -> Result<()> {
        let inserted = ingest::run(&self.store, &self.discovery, &self.config.channels).await?;
        info!(inserted, "ingest finished");
        Ok(())
    }

    pub async fn run_pending_jobs(&self, limit: Option<usize>) -> Result<usize> {
        jobs::run_pending(
            &self.store,
            &self.resolver,
            &self.extractor,
            &self.ocr,
            &self.notifier,
            &self.validator,
            &self.config,
            &self.worker_id,
            limit.unwrap_or(self.config.service.job_batch_size),
        )
        .await
    }

    pub async fn process_video_immediately(&self, video_id: i64) -> Result<()> {
        let result = process_video::run(
            &self.store,
            &self.resolver,
            &self.extractor,
            &self.ocr,
            &self.validator,
            &self.config,
            &self.worker_id,
            0,
            video_id,
        )
        .await;

        match result {
            Ok(()) => self.print_video_status(video_id).await,
            Err(error) => {
                let _ = self
                    .store
                    .mark_video_processing_failed_current(video_id, &error.to_string())
                    .await;
                let _ = self.print_video_status(video_id).await;
                Err(error)
            }
        }
    }

    pub async fn process_video_url(&self, url: &str) -> Result<()> {
        let external_id = extract_video_id_from_url(url)?;
        let channel = self.store.ensure_manual_channel("Manual URL").await?;
        let discovered = crate::domain::DiscoveredVideo {
            external_id: external_id.clone(),
            url: url.to_string(),
            title: external_id.clone(),
            description: Some("manual URL submission".to_string()),
            published_at: Utc::now(),
            thumbnail_url: Some(format!(
                "https://i.ytimg.com/vi/{external_id}/hqdefault.jpg"
            )),
        };
        let outcome = self.store.upsert_video(channel.id, &discovered).await?;
        self.process_video_immediately(outcome.video.id).await
    }

    pub async fn print_video_status(&self, video_id: i64) -> Result<()> {
        let summary = self.store.get_video_status_summary(video_id).await?;
        let detected_codes = self
            .store
            .list_detected_codes_for_video(video_id, 10)
            .await?;
        render_video_status(&summary, &detected_codes);
        Ok(())
    }

    pub async fn print_video_status_url(&self, url: &str) -> Result<()> {
        let external_id = extract_video_id_from_url(url)?;
        let summary = self
            .store
            .get_latest_video_status_by_external_id(&external_id)
            .await?;
        let detected_codes = self
            .store
            .list_detected_codes_for_video(summary.video_id, 10)
            .await?;
        render_video_status(&summary, &detected_codes);
        Ok(())
    }

    pub async fn run_service(&self) -> Result<()> {
        let mut next_ingest_at = tokio::time::Instant::now();

        loop {
            if tokio::time::Instant::now() >= next_ingest_at {
                self.ingest_once().await?;
                next_ingest_at = tokio::time::Instant::now()
                    + Duration::from_secs(self.config.service.poll_interval_seconds);
            }

            let processed = self.run_pending_jobs(None).await?;
            let sleep_seconds = if processed == 0 {
                self.config.service.worker_idle_seconds
            } else {
                1
            };
            tokio::time::sleep(Duration::from_secs(sleep_seconds)).await;
        }
    }
}

fn render_video_status(summary: &VideoStatusSummary, detected_codes: &[DetectedCodeSummary]) {
    println!(
        "video {} status: {} / {}",
        summary.video_id,
        summary.processing_state.as_deref().unwrap_or("unknown"),
        summary.processing_stage.as_deref().unwrap_or("unknown")
    );
    println!("title: {}", summary.title);
    println!("url: {}", summary.url);

    if let Some(duration_seconds) = summary.duration_seconds {
        println!("duration_seconds: {duration_seconds}");
    }

    println!(
        "frames: {} | ocr_observations: {} | detected_codes: {} | notifications: {}",
        summary.frame_candidate_count,
        summary.ocr_observation_count,
        summary.detected_code_count,
        summary.notification_count
    );

    if let Some(started_at) = &summary.started_at {
        println!("started_at: {started_at}");
    }
    if let Some(completed_at) = &summary.completed_at {
        println!("completed_at: {completed_at}");
    }
    if let Some(last_processed_at) = &summary.last_processed_at {
        println!("last_processed_at: {last_processed_at}");
    }

    if let Some(error) = summary
        .processing_error_message
        .as_deref()
        .or(summary.video_error_message.as_deref())
    {
        println!("last_error: {error}");
    }

    if detected_codes.is_empty() {
        if summary.processing_state.as_deref() == Some("completed") {
            println!("result: no codes detected");
        }
        return;
    }

    for code in detected_codes {
        println!(
            "code: {} | score: {:.1} | status: {} | window_ms: {}-{}",
            code.normalized_code,
            code.confidence_score,
            code.status,
            code.first_seen_ms,
            code.last_seen_ms
        );
    }
}
