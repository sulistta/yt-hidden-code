use std::path::{Path, PathBuf};

use regex::Regex;
use rustube::{Video, url::Url};
use tokio::process::Command;

use crate::{
    Result,
    adapters::run_command,
    config::{IngestConfig, PipelineConfig},
    domain::{
        ExtractedFrame, FrameExtractionPlan, FrameExtractor, PassKind, ResolvedVideoAsset,
        VideoAssetResolver, VideoRecord,
    },
    error::AppError,
};

#[derive(Debug, Clone)]
pub struct RustubeAssetResolver {
    timeout_seconds: u64,
}

#[derive(Debug, Clone)]
pub struct FfmpegFrameExtractor {
    ffmpeg_bin: String,
    ffprobe_bin: String,
    timeout_seconds: u64,
}

impl RustubeAssetResolver {
    pub fn new(config: &IngestConfig) -> Self {
        Self {
            timeout_seconds: config.download_timeout_seconds,
        }
    }
}

#[async_trait::async_trait]
impl VideoAssetResolver for RustubeAssetResolver {
    async fn resolve(&self, video: &VideoRecord, workdir: &Path) -> Result<ResolvedVideoAsset> {
        tokio::fs::create_dir_all(workdir).await?;
        let url = Url::parse(&video.url).map_err(|error| {
            AppError::Parse(format!("invalid video URL `{}`: {error}", video.url))
        })?;

        let download = tokio::time::timeout(
            std::time::Duration::from_secs(self.timeout_seconds),
            async move {
                let youtube_video =
                    Video::from_url(&url)
                        .await
                        .map_err(|error| AppError::ExternalTool {
                            tool: "rustube".to_string(),
                            message: error.to_string(),
                            retryable: true,
                        })?;
                let stream = youtube_video
                    .best_quality()
                    .or_else(|| {
                        youtube_video
                            .streams()
                            .iter()
                            .filter(|stream| {
                                stream.includes_video_track && stream.includes_audio_track
                            })
                            .max_by_key(|stream| stream.quality_label)
                    })
                    .ok_or_else(|| AppError::ExternalTool {
                        tool: "rustube".to_string(),
                        message: "no downloadable progressive stream found".to_string(),
                        retryable: false,
                    })?;

                stream
                    .download_to_dir(workdir)
                    .await
                    .map_err(|error| AppError::ExternalTool {
                        tool: "rustube".to_string(),
                        message: error.to_string(),
                        retryable: true,
                    })
            },
        )
        .await
        .map_err(|_| AppError::ExternalTool {
            tool: "rustube".to_string(),
            message: format!(
                "timed out after {}s while downloading {}",
                self.timeout_seconds, video.url
            ),
            retryable: true,
        })??;

        Ok(ResolvedVideoAsset { path: download })
    }
}

impl FfmpegFrameExtractor {
    pub fn new(config: &PipelineConfig) -> Self {
        Self {
            ffmpeg_bin: config.ffmpeg_bin.clone(),
            ffprobe_bin: config.ffprobe_bin.clone(),
            timeout_seconds: config.command_timeout_seconds,
        }
    }
}

#[async_trait::async_trait]
impl FrameExtractor for FfmpegFrameExtractor {
    async fn probe_duration(&self, video_path: &Path) -> Result<f64> {
        let mut command = Command::new(&self.ffprobe_bin);
        command
            .arg("-v")
            .arg("error")
            .arg("-show_entries")
            .arg("format=duration")
            .arg("-of")
            .arg("default=noprint_wrappers=1:nokey=1")
            .arg(video_path);
        let output =
            run_command(&mut command, &self.ffprobe_bin, self.timeout_seconds, true).await?;
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        stdout.parse::<f64>().map_err(|error| {
            AppError::Parse(format!(
                "failed to parse ffprobe duration `{stdout}`: {error}"
            ))
        })
    }

    async fn extract_frames(
        &self,
        video_path: &Path,
        output_dir: &Path,
        plan: &FrameExtractionPlan,
    ) -> Result<Vec<ExtractedFrame>> {
        if output_dir.exists() {
            let _ = tokio::fs::remove_dir_all(output_dir).await;
        }
        tokio::fs::create_dir_all(output_dir).await?;

        let output_pattern = output_dir.join("frame_%06d.jpg");
        let mut command = Command::new(&self.ffmpeg_bin);
        command
            .arg("-hide_banner")
            .arg("-loglevel")
            .arg("info")
            .arg("-y");

        if let Some(start_seconds) = plan.start_seconds {
            command.arg("-ss").arg(format!("{start_seconds:.3}"));
        }

        command.arg("-i").arg(video_path);

        if let (Some(start_seconds), Some(end_seconds)) = (plan.start_seconds, plan.end_seconds) {
            let duration = (end_seconds - start_seconds).max(0.1);
            command.arg("-t").arg(format!("{duration:.3}"));
        } else if let Some(end_seconds) = plan.end_seconds {
            command.arg("-t").arg(format!("{end_seconds:.3}"));
        }

        let filter = match plan.pass_kind {
            PassKind::Baseline | PassKind::DenseWindow => format!(
                "fps={:.3},scale={}:-2,showinfo",
                plan.fps.unwrap_or(1.0),
                plan.scale_width
            ),
            PassKind::SceneRelevant => format!(
                "select='gt(scene,{:.3})',scale={}:-2,showinfo",
                plan.scene_threshold.unwrap_or(0.08),
                plan.scale_width
            ),
        };

        command.arg("-vf").arg(filter);
        if matches!(plan.pass_kind, PassKind::SceneRelevant) {
            command.arg("-vsync").arg("vfr");
        }
        command.arg("-q:v").arg("2").arg(output_pattern);

        let output =
            run_command(&mut command, &self.ffmpeg_bin, self.timeout_seconds, true).await?;
        let stderr = String::from_utf8_lossy(&output.stderr).to_string();
        let files = read_sorted_files(output_dir).await?;

        if files.is_empty() {
            return Ok(vec![]);
        }

        let timestamps = parse_pts_times(&stderr);
        let selection_reason = match plan.pass_kind {
            PassKind::Baseline => "uniform_sample",
            PassKind::SceneRelevant => "scene_change",
            PassKind::DenseWindow => "dense_recheck",
        };

        Ok(files
            .into_iter()
            .enumerate()
            .map(|(index, path)| {
                let timestamp_ms = timestamps
                    .get(index)
                    .copied()
                    .unwrap_or_else(|| fallback_timestamp_ms(index, plan));
                ExtractedFrame {
                    path,
                    timestamp_ms,
                    pass_kind: plan.pass_kind,
                    selection_reason: selection_reason.to_string(),
                }
            })
            .collect())
    }
}

async fn read_sorted_files(directory: &Path) -> Result<Vec<PathBuf>> {
    let mut reader = tokio::fs::read_dir(directory).await?;
    let mut files = Vec::new();
    while let Some(entry) = reader.next_entry().await? {
        let path = entry.path();
        if path.is_file() {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

fn parse_pts_times(stderr: &str) -> Vec<i64> {
    let regex = Regex::new(r"pts_time:([0-9]+(?:\.[0-9]+)?)").expect("valid regex");
    regex
        .captures_iter(stderr)
        .filter_map(|captures| captures.get(1))
        .filter_map(|capture| capture.as_str().parse::<f64>().ok())
        .map(|seconds| (seconds * 1000.0).round() as i64)
        .collect()
}

fn fallback_timestamp_ms(index: usize, plan: &FrameExtractionPlan) -> i64 {
    let base_ms = (plan.start_seconds.unwrap_or(0.0) * 1000.0).round() as i64;
    match plan.fps {
        Some(fps) if fps > 0.0 => base_ms + ((index as f64 / fps) * 1000.0).round() as i64,
        _ => base_ms + (index as i64 * 1000),
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::{FrameExtractionPlan, PassKind};

    #[test]
    fn parses_pts_times_from_ffmpeg_output() {
        let parsed = super::parse_pts_times(
            "[Parsed_showinfo_0 @ 0x0] n:0 pts:0 pts_time:0.000\n[Parsed_showinfo_0 @ 0x0] n:1 pts:1 pts_time:2.500",
        );
        assert_eq!(parsed, vec![0, 2500]);
    }

    #[test]
    fn falls_back_to_sampling_fps() {
        let plan = FrameExtractionPlan {
            pass_kind: PassKind::Baseline,
            start_seconds: Some(10.0),
            end_seconds: None,
            fps: Some(2.0),
            scale_width: 1280,
            scene_threshold: None,
        };
        assert_eq!(super::fallback_timestamp_ms(3, &plan), 11500);
    }
}
