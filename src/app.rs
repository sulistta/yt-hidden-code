use std::time::Duration;

use tracing::info;
use uuid::Uuid;

use crate::{
    Result,
    adapters::{
        discord::DiscordWebhookSender,
        ocr::LocalOcrEngine,
        storage::SqliteStore,
        video::{FfmpegFrameExtractor, RustubeAssetResolver},
        youtube::YoutubeFeedDiscovery,
    },
    config::AppConfig,
    domain::DetectionValidator,
    error::AppError,
    use_cases::{ingest, jobs, process_video},
};

#[derive(Debug, Clone)]
pub struct App {
    config: AppConfig,
    store: SqliteStore,
    discovery: YoutubeFeedDiscovery,
    resolver: RustubeAssetResolver,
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

        let discovery = YoutubeFeedDiscovery::new(&config.ingest)?;
        let resolver = RustubeAssetResolver::new(&config.ingest);
        let extractor = FfmpegFrameExtractor::new(&config.pipeline);
        let ocr = LocalOcrEngine::new(&config.ocr)?;
        let notifier = DiscordWebhookSender::new(&config.discord)?;
        let validator = DetectionValidator::from_config(&config.ocr)?;
        let worker_id = format!("worker-{}", Uuid::new_v4());

        Ok(Self {
            config,
            store,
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
        process_video::run(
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
        .await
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
