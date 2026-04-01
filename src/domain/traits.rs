use std::path::Path;

use async_trait::async_trait;

use crate::{
    Result,
    config::OcrConfig,
    domain::{
        ChannelRecord, DiscoveredVideo, ExtractedFrame, FrameExtractionPlan, NotificationDelivery,
        NotificationRequest, OcrResult, ResolvedVideoAsset, VideoRecord,
    },
};

#[async_trait]
pub trait VideoDiscoverySource: Send + Sync {
    async fn discover_channel(&self, channel: &ChannelRecord) -> Result<Vec<DiscoveredVideo>>;
}

#[async_trait]
pub trait VideoAssetResolver: Send + Sync {
    async fn resolve(&self, video: &VideoRecord, workdir: &Path) -> Result<ResolvedVideoAsset>;
}

#[async_trait]
pub trait FrameExtractor: Send + Sync {
    async fn probe_duration(&self, video_path: &Path) -> Result<f64>;

    async fn extract_frames(
        &self,
        video_path: &Path,
        output_dir: &Path,
        plan: &FrameExtractionPlan,
    ) -> Result<Vec<ExtractedFrame>>;
}

#[async_trait]
pub trait OcrEngine: Send + Sync {
    async fn read_frame(
        &self,
        frame: &ExtractedFrame,
        output_dir: &Path,
        config: &OcrConfig,
    ) -> Result<Vec<OcrResult>>;
}

#[async_trait]
pub trait NotificationSender: Send + Sync {
    async fn send(&self, request: NotificationRequest) -> Result<NotificationDelivery>;
}
