use std::{path::Path, sync::Arc};

use chrono::{TimeZone, Utc};
use tempfile::tempdir;
use tokio::sync::Mutex;

use yt_hidden_code_watcher::{
    adapters::storage::SqliteStore,
    config::{AppConfig, ChannelConfig, DatabaseConfig},
    domain::{
        ChannelRecord, DiscoveredVideo, ExtractedFrame, FrameExtractionPlan, FrameExtractor,
        NotificationDelivery, NotificationRequest, NotificationSender, OcrEngine, OcrLine,
        OcrResult, PassKind, ResolvedVideoAsset, VideoAssetResolver, VideoDiscoverySource,
        VideoRecord,
    },
    use_cases::{ingest, jobs},
};

#[derive(Clone)]
struct FakeDiscovery;

#[async_trait::async_trait]
impl VideoDiscoverySource for FakeDiscovery {
    async fn discover_channel(
        &self,
        _channel: &ChannelRecord,
    ) -> yt_hidden_code_watcher::Result<Vec<DiscoveredVideo>> {
        Ok(vec![DiscoveredVideo {
            external_id: "abc123XYZ09".to_string(),
            url: "https://www.youtube.com/watch?v=abc123XYZ09".to_string(),
            title: "Fixture Video".to_string(),
            description: Some("integration test video".to_string()),
            published_at: Utc.with_ymd_and_hms(2026, 3, 31, 20, 0, 0).unwrap(),
            thumbnail_url: None,
        }])
    }
}

#[derive(Clone)]
struct FakeResolver {
    asset_path: Arc<Mutex<Option<std::path::PathBuf>>>,
}

#[async_trait::async_trait]
impl VideoAssetResolver for FakeResolver {
    async fn resolve(
        &self,
        _video: &VideoRecord,
        workdir: &Path,
    ) -> yt_hidden_code_watcher::Result<ResolvedVideoAsset> {
        tokio::fs::create_dir_all(workdir).await?;
        let path = workdir.join("fake.mp4");
        tokio::fs::write(&path, b"fake").await?;
        *self.asset_path.lock().await = Some(path.clone());
        Ok(ResolvedVideoAsset { path })
    }
}

#[derive(Clone)]
struct FakeExtractor;

#[async_trait::async_trait]
impl FrameExtractor for FakeExtractor {
    async fn probe_duration(&self, _video_path: &Path) -> yt_hidden_code_watcher::Result<f64> {
        Ok(30.0)
    }

    async fn extract_frames(
        &self,
        _video_path: &Path,
        output_dir: &Path,
        plan: &FrameExtractionPlan,
    ) -> yt_hidden_code_watcher::Result<Vec<ExtractedFrame>> {
        tokio::fs::create_dir_all(output_dir).await?;
        if matches!(
            plan.pass_kind,
            PassKind::SceneRelevant | PassKind::DenseWindow
        ) {
            return Ok(vec![]);
        }

        let frame_path = output_dir.join("frame_000001.jpg");
        tokio::fs::write(&frame_path, b"frame").await?;
        Ok(vec![ExtractedFrame {
            path: frame_path,
            timestamp_ms: 1000,
            pass_kind: plan.pass_kind,
            selection_reason: "fixture".to_string(),
        }])
    }
}

#[derive(Clone)]
struct FakeOcr;

#[async_trait::async_trait]
impl OcrEngine for FakeOcr {
    async fn read_frame(
        &self,
        _frame: &ExtractedFrame,
        _output_dir: &Path,
        _config: &yt_hidden_code_watcher::config::OcrConfig,
    ) -> yt_hidden_code_watcher::Result<Vec<OcrResult>> {
        Ok(vec![fake_result("psm6"), fake_result("psm11")])
    }
}

#[derive(Clone, Default)]
struct FakeNotifier {
    sent: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl NotificationSender for FakeNotifier {
    async fn send(
        &self,
        request: NotificationRequest,
    ) -> yt_hidden_code_watcher::Result<NotificationDelivery> {
        self.sent.lock().await.push(request.code);
        Ok(NotificationDelivery {
            status_code: 204,
            body: String::new(),
        })
    }
}

fn fake_result(variant: &str) -> OcrResult {
    OcrResult {
        engine: "tesseract".to_string(),
        variant: variant.to_string(),
        raw_text: "AB12-CD34-EF56".to_string(),
        normalized_text: "AB12-CD34-EF56".to_string(),
        mean_confidence: 95.0,
        token_count: 1,
        lines: vec![OcrLine {
            text: "AB12-CD34-EF56".to_string(),
            mean_confidence: 95.0,
        }],
    }
}

#[tokio::test]
async fn runs_ingest_process_and_notification_pipeline() {
    let temp = tempdir().unwrap();
    let mut config = AppConfig::default();
    config.database = DatabaseConfig {
        path: temp.path().join("integration.sqlite"),
    };
    config.pipeline.temp_dir = temp.path().join("tmp");
    config.discord.enabled = true;
    config.discord.webhook_url = "https://discord.invalid/webhook".to_string();
    config.channels = vec![ChannelConfig {
        label: "Fixture Channel".to_string(),
        channel_id: "UC_fixture".to_string(),
        poll_interval_seconds: 60,
        active: true,
        feed_url: None,
    }];

    let store = SqliteStore::new(&config.database).await.unwrap();
    store.migrate().await.unwrap();

    let discovery = FakeDiscovery;
    let resolver = FakeResolver {
        asset_path: Arc::new(Mutex::new(None)),
    };
    let extractor = FakeExtractor;
    let ocr = FakeOcr;
    let notifier = FakeNotifier::default();
    let validator =
        yt_hidden_code_watcher::domain::DetectionValidator::from_config(&config.ocr).unwrap();

    let inserted = ingest::run(&store, &discovery, &config.channels)
        .await
        .unwrap();
    assert_eq!(inserted, 1);

    let processed = jobs::run_pending(
        &store,
        &resolver,
        &extractor,
        &ocr,
        &notifier,
        &validator,
        &config,
        "test-worker",
        4,
    )
    .await
    .unwrap();
    assert_eq!(processed, 2);

    let sent = notifier.sent.lock().await;
    assert_eq!(sent.as_slice(), ["AB12-CD34-EF56"]);
}
