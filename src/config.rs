use std::{
    path::{Path, PathBuf},
    sync::Once,
};

use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::{Result, error::AppError};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct AppConfig {
    pub service: ServiceConfig,
    pub database: DatabaseConfig,
    pub logging: LoggingConfig,
    pub tools: ToolsConfig,
    pub ingest: IngestConfig,
    pub pipeline: PipelineConfig,
    pub ocr: OcrConfig,
    pub discord: DiscordConfig,
    pub channels: Vec<ChannelConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct ServiceConfig {
    pub poll_interval_seconds: u64,
    pub job_batch_size: usize,
    pub lease_seconds: i64,
    pub retry_base_seconds: i64,
    pub retry_max_seconds: i64,
    pub worker_idle_seconds: u64,
    pub auto_migrate: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct DatabaseConfig {
    pub path: PathBuf,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
    pub json: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct ToolsConfig {
    pub prefer_local_ytdlp: bool,
    pub ytdlp_path: PathBuf,
    pub ytdlp_url: String,
    pub ytdlp_js_runtime: String,
    pub ytdlp_cookies_path: PathBuf,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct IngestConfig {
    pub request_timeout_seconds: u64,
    pub download_timeout_seconds: u64,
    pub youtube_feed_base: String,
    pub user_agent: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct PipelineConfig {
    pub temp_dir: PathBuf,
    pub keep_temp: bool,
    pub ffmpeg_bin: String,
    pub ffprobe_bin: String,
    pub command_timeout_seconds: u64,
    pub scale_width: u32,
    pub scene_detection_enabled: bool,
    pub scene_threshold: f64,
    pub dense_window_seconds: u64,
    pub dense_window_fps: f64,
    pub suspicious_window_merge_seconds: u64,
    pub max_dense_windows: usize,
    pub baseline_fps_short: f64,
    pub baseline_fps_medium: f64,
    pub baseline_fps_long: f64,
    pub short_video_minutes: u64,
    pub medium_video_minutes: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct OcrConfig {
    pub model_dir: PathBuf,
    pub detection_model_name: String,
    pub recognition_model_name: String,
    pub detection_model_url: String,
    pub recognition_model_url: String,
    pub max_variant_dimension: u32,
    pub min_mean_confidence: f64,
    pub suspicious_score: f64,
    pub detection_score: f64,
    pub notify_score: f64,
    pub noise_words: Vec<String>,
    pub formats: Vec<CodeFormatConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct DiscordConfig {
    pub enabled: bool,
    pub webhook_url: String,
    pub username: String,
    pub mention: String,
    pub min_confidence: f64,
    pub max_retries: u32,
    pub base_retry_seconds: i64,
    pub max_retry_seconds: i64,
    pub request_timeout_seconds: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct ChannelConfig {
    pub label: String,
    pub channel_id: String,
    pub poll_interval_seconds: i64,
    pub active: bool,
    pub feed_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct CodeFormatConfig {
    pub id: String,
    pub regex: String,
    pub min_len: usize,
    pub max_len: usize,
    pub min_score_to_alert: f64,
    pub allow_ambiguous_replacements: bool,
    pub strip_separators_for_dedupe: bool,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            service: ServiceConfig::default(),
            database: DatabaseConfig::default(),
            logging: LoggingConfig::default(),
            tools: ToolsConfig::default(),
            ingest: IngestConfig::default(),
            pipeline: PipelineConfig::default(),
            ocr: OcrConfig::default(),
            discord: DiscordConfig::default(),
            channels: vec![],
        }
    }
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            poll_interval_seconds: 120,
            job_batch_size: 8,
            lease_seconds: 600,
            retry_base_seconds: 5,
            retry_max_seconds: 600,
            worker_idle_seconds: 10,
            auto_migrate: true,
        }
    }
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::from("data/yt_hidden_code_watcher.db"),
        }
    }
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            json: true,
        }
    }
}

impl Default for ToolsConfig {
    fn default() -> Self {
        Self {
            prefer_local_ytdlp: true,
            ytdlp_path: PathBuf::from("tools/bin/yt-dlp"),
            ytdlp_url: "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp"
                .to_string(),
            ytdlp_js_runtime: String::new(),
            ytdlp_cookies_path: PathBuf::from("cookies.txt"),
        }
    }
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            request_timeout_seconds: 20,
            download_timeout_seconds: 1800,
            youtube_feed_base: "https://www.youtube.com/feeds/videos.xml".to_string(),
            user_agent: "yt-hidden-code-watcher/0.1.0".to_string(),
        }
    }
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            temp_dir: PathBuf::from("tmp/jobs"),
            keep_temp: false,
            ffmpeg_bin: "ffmpeg".to_string(),
            ffprobe_bin: "ffprobe".to_string(),
            command_timeout_seconds: 300,
            scale_width: 1280,
            scene_detection_enabled: true,
            scene_threshold: 0.08,
            dense_window_seconds: 4,
            dense_window_fps: 4.0,
            suspicious_window_merge_seconds: 3,
            max_dense_windows: 8,
            baseline_fps_short: 1.0,
            baseline_fps_medium: 0.5,
            baseline_fps_long: 0.2,
            short_video_minutes: 10,
            medium_video_minutes: 60,
        }
    }
}

impl Default for OcrConfig {
    fn default() -> Self {
        Self {
            model_dir: PathBuf::from("models/ocrs"),
            detection_model_name: "text-detection.rten".to_string(),
            recognition_model_name: "text-recognition.rten".to_string(),
            detection_model_url:
                "https://ocrs-models.s3-accelerate.amazonaws.com/text-detection.rten".to_string(),
            recognition_model_url:
                "https://ocrs-models.s3-accelerate.amazonaws.com/text-recognition.rten".to_string(),
            max_variant_dimension: 1600,
            min_mean_confidence: 35.0,
            suspicious_score: 50.0,
            detection_score: 70.0,
            notify_score: 80.0,
            noise_words: vec![
                "SUBSCRIBE".to_string(),
                "LIVE".to_string(),
                "SHORTS".to_string(),
                "CHAT".to_string(),
                "LIKE".to_string(),
                "FOLLOW".to_string(),
                "COMMENT".to_string(),
            ],
            formats: vec![
                CodeFormatConfig {
                    id: "generic_alnum_8_16".to_string(),
                    regex: "^[A-Z0-9]{8,16}$".to_string(),
                    min_len: 8,
                    max_len: 16,
                    min_score_to_alert: 80.0,
                    allow_ambiguous_replacements: true,
                    strip_separators_for_dedupe: true,
                },
                CodeFormatConfig {
                    id: "segmented_code".to_string(),
                    regex: "^[A-Z0-9]{4}-[A-Z0-9]{4}(-[A-Z0-9]{4})?$".to_string(),
                    min_len: 9,
                    max_len: 14,
                    min_score_to_alert: 80.0,
                    allow_ambiguous_replacements: true,
                    strip_separators_for_dedupe: true,
                },
                CodeFormatConfig {
                    id: "segmented_code_5x4".to_string(),
                    regex: "^[A-Z0-9]{5}(?:-[A-Z0-9]{5}){3}$".to_string(),
                    min_len: 23,
                    max_len: 23,
                    min_score_to_alert: 80.0,
                    allow_ambiguous_replacements: true,
                    strip_separators_for_dedupe: true,
                },
            ],
        }
    }
}

impl Default for DiscordConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            webhook_url: String::new(),
            username: "YT Hidden Code Watcher".to_string(),
            mention: String::new(),
            min_confidence: 80.0,
            max_retries: 4,
            base_retry_seconds: 1,
            max_retry_seconds: 60,
            request_timeout_seconds: 15,
        }
    }
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            label: String::new(),
            channel_id: String::new(),
            poll_interval_seconds: 300,
            active: true,
            feed_url: None,
        }
    }
}

impl Default for CodeFormatConfig {
    fn default() -> Self {
        Self {
            id: "generic".to_string(),
            regex: "^[A-Z0-9]{8,16}$".to_string(),
            min_len: 8,
            max_len: 16,
            min_score_to_alert: 80.0,
            allow_ambiguous_replacements: true,
            strip_separators_for_dedupe: true,
        }
    }
}

impl AppConfig {
    pub fn load() -> Result<Self> {
        let loaded = config::Config::builder()
            .add_source(config::File::with_name("config/default").required(false))
            .add_source(config::File::with_name("config/local").required(false))
            .add_source(config::Environment::with_prefix("YTHCW").separator("__"))
            .build()?
            .try_deserialize::<Self>()?;

        loaded.validate()?;
        Ok(loaded)
    }

    pub fn init_logging(&self) {
        static INIT_LOGGER: Once = Once::new();
        let level = self.logging.level.clone();
        let json = self.logging.json;
        INIT_LOGGER.call_once(move || {
            let filter = tracing_subscriber::EnvFilter::try_new(level)
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

            let builder = tracing_subscriber::fmt().with_env_filter(filter);
            if json {
                builder.json().init();
            } else {
                builder.compact().init();
            }
        });
    }

    fn validate(&self) -> Result<()> {
        if self
            .channels
            .iter()
            .any(|channel| channel.channel_id.trim().is_empty())
        {
            return Err(AppError::InvalidConfig(
                "all configured channels must have a non-empty channel_id".to_string(),
            ));
        }

        if self.ocr.formats.is_empty() {
            return Err(AppError::InvalidConfig(
                "at least one OCR code format must be configured".to_string(),
            ));
        }

        if self.ocr.detection_model_url.trim().is_empty()
            || self.ocr.recognition_model_url.trim().is_empty()
        {
            return Err(AppError::InvalidConfig(
                "OCR model download URLs must be configured".to_string(),
            ));
        }

        for format in &self.ocr.formats {
            let _ = Regex::new(&format.regex)?;
            if format.min_len == 0 || format.max_len < format.min_len {
                return Err(AppError::InvalidConfig(format!(
                    "invalid length bounds for OCR format `{}`",
                    format.id
                )));
            }
        }

        if self.tools.ytdlp_url.trim().is_empty() {
            return Err(AppError::InvalidConfig(
                "tools.ytdlp_url must not be empty".to_string(),
            ));
        }

        Ok(())
    }
}

impl DatabaseConfig {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl PipelineConfig {
    pub fn sampling_fps(&self, duration_seconds: f64) -> f64 {
        let duration_minutes = duration_seconds / 60.0;
        if duration_minutes <= self.short_video_minutes as f64 {
            self.baseline_fps_short
        } else if duration_minutes <= self.medium_video_minutes as f64 {
            self.baseline_fps_medium
        } else {
            self.baseline_fps_long
        }
    }
}

impl OcrConfig {
    pub fn detection_model_path(&self) -> PathBuf {
        self.model_dir.join(&self.detection_model_name)
    }

    pub fn recognition_model_path(&self) -> PathBuf {
        self.model_dir.join(&self.recognition_model_name)
    }
}

impl ToolsConfig {
    pub fn ytdlp_exists(&self) -> bool {
        self.ytdlp_path.exists()
    }

    pub fn ytdlp_cookies(&self) -> Option<&Path> {
        if self.ytdlp_cookies_path.as_os_str().is_empty() {
            return None;
        }

        Some(self.ytdlp_cookies_path.as_path())
    }
}
