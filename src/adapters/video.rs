use std::path::{Path, PathBuf};

use regex::Regex;
use rusty_ytdl::{Video, VideoOptions, VideoQuality, VideoSearchOptions};
use tokio::process::Command;

use crate::{
    Result,
    adapters::run_command,
    config::{IngestConfig, PipelineConfig, ToolsConfig},
    domain::{
        ExtractedFrame, FrameExtractionPlan, FrameExtractor, PassKind, ResolvedVideoAsset,
        VideoAssetResolver, VideoRecord,
    },
    error::AppError,
};

#[derive(Debug, Clone)]
pub struct HybridVideoAssetResolver {
    timeout_seconds: u64,
    local_ytdlp_path: PathBuf,
    prefer_local_ytdlp: bool,
    ytdlp_js_runtime: Option<String>,
    ytdlp_cookies_path: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct FfmpegFrameExtractor {
    ffmpeg_bin: String,
    ffprobe_bin: String,
    timeout_seconds: u64,
}

impl HybridVideoAssetResolver {
    pub fn new(config: &IngestConfig, tools: &ToolsConfig) -> Self {
        Self {
            timeout_seconds: config.download_timeout_seconds,
            local_ytdlp_path: tools.ytdlp_path.clone(),
            prefer_local_ytdlp: tools.prefer_local_ytdlp,
            ytdlp_js_runtime: if tools.ytdlp_js_runtime.trim().is_empty() {
                None
            } else {
                Some(tools.ytdlp_js_runtime.trim().to_string())
            },
            ytdlp_cookies_path: tools.ytdlp_cookies().map(Path::to_path_buf),
        }
    }
}

#[async_trait::async_trait]
impl VideoAssetResolver for HybridVideoAssetResolver {
    async fn resolve(&self, video: &VideoRecord, workdir: &Path) -> Result<ResolvedVideoAsset> {
        tokio::fs::create_dir_all(workdir).await?;

        let mut errors = Vec::new();
        if self.prefer_local_ytdlp && self.local_ytdlp_path.exists() {
            match self.resolve_with_local_ytdlp(video, workdir).await {
                Ok(asset) => return Ok(asset),
                Err(error) => errors.push(format!("local yt-dlp: {error}")),
            }
        }

        match self.resolve_with_rusty_ytdl(video, workdir).await {
            Ok(asset) => return Ok(asset),
            Err(error) => errors.push(format!("rusty_ytdl: {error}")),
        }

        if !self.prefer_local_ytdlp && self.local_ytdlp_path.exists() {
            match self.resolve_with_local_ytdlp(video, workdir).await {
                Ok(asset) => return Ok(asset),
                Err(error) => errors.push(format!("local yt-dlp: {error}")),
            }
        }

        if !self.local_ytdlp_path.exists() {
            errors.push(format!(
                "local yt-dlp not found at {}. Run `cargo run -- tools fetch`",
                self.local_ytdlp_path.to_string_lossy()
            ));
        }

        Err(AppError::ExternalTool {
            tool: "video_resolver".to_string(),
            message: errors.join(" | "),
            retryable: true,
        })
    }
}

impl HybridVideoAssetResolver {
    async fn resolve_with_rusty_ytdl(
        &self,
        video: &VideoRecord,
        workdir: &Path,
    ) -> Result<ResolvedVideoAsset> {
        let output_path = workdir.join("video.mp4");
        let url = video.url.clone();

        let download = tokio::time::timeout(
            std::time::Duration::from_secs(self.timeout_seconds),
            async move {
                let youtube_video = Video::new_with_options(
                    url,
                    VideoOptions {
                        quality: VideoQuality::Highest,
                        filter: VideoSearchOptions::VideoAudio,
                        ..Default::default()
                    },
                )
                .map_err(|error| AppError::ExternalTool {
                    tool: "rusty_ytdl".to_string(),
                    message: error.to_string(),
                    retryable: true,
                })?;

                youtube_video
                    .download(&output_path)
                    .await
                    .map_err(|error| AppError::ExternalTool {
                        tool: "rusty_ytdl".to_string(),
                        message: error.to_string(),
                        retryable: true,
                    })?;

                if !output_path.exists() {
                    return Err(AppError::ExternalTool {
                        tool: "rusty_ytdl".to_string(),
                        message: "download finished without writing the expected output file"
                            .to_string(),
                        retryable: true,
                    });
                }

                Ok(output_path)
            },
        )
        .await
        .map_err(|_| AppError::ExternalTool {
            tool: "rusty_ytdl".to_string(),
            message: format!(
                "timed out after {}s while downloading {}",
                self.timeout_seconds, video.url
            ),
            retryable: true,
        })??;

        Ok(ResolvedVideoAsset { path: download })
    }

    async fn resolve_with_local_ytdlp(
        &self,
        video: &VideoRecord,
        workdir: &Path,
    ) -> Result<ResolvedVideoAsset> {
        let output_template = workdir.join("video.%(ext)s");
        let output_template = output_template.to_string_lossy().to_string();

        let mut command = Command::new(&self.local_ytdlp_path);
        command
            .arg("--no-progress")
            .arg("--no-part")
            .arg("--no-playlist")
            .arg("--merge-output-format")
            .arg("mp4")
            .arg("-f")
            .arg("bestvideo+bestaudio/best")
            .arg("-o")
            .arg(&output_template);

        if let Some(js_runtime) = &self.ytdlp_js_runtime {
            command.arg("--js-runtimes").arg(js_runtime);
        }

        if let Some(cookies_path) = &self.ytdlp_cookies_path
            && cookies_path.exists()
        {
            command.arg("--cookies").arg(cookies_path);
        }

        command.arg(&video.url);
        run_command(
            &mut command,
            self.local_ytdlp_path.to_string_lossy().as_ref(),
            self.timeout_seconds,
            true,
        )
        .await?;

        let mut entries = read_sorted_files(workdir).await?;
        let asset = entries
            .drain(..)
            .find(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .map(|name| name.starts_with("video."))
                    .unwrap_or(false)
            })
            .ok_or_else(|| AppError::ExternalTool {
                tool: "yt-dlp".to_string(),
                message: "yt-dlp finished without creating a downloadable asset".to_string(),
                retryable: true,
            })?;

        Ok(ResolvedVideoAsset { path: asset })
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

    fn command_timeout_for_plan(&self, plan: &FrameExtractionPlan) -> u64 {
        let duration_seconds = match (plan.start_seconds, plan.end_seconds) {
            (Some(start), Some(end)) => (end - start).max(0.0),
            (None, Some(end)) => end.max(0.0),
            _ => 0.0,
        };
        let duration_minutes = (duration_seconds / 60.0).ceil() as u64;
        let estimated = match plan.pass_kind {
            PassKind::Baseline | PassKind::DenseWindow => 120 + (duration_minutes * 15),
            PassKind::SceneRelevant => 180 + (duration_minutes * 30),
        };
        self.timeout_seconds.max(estimated)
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

        let command_timeout = self.command_timeout_for_plan(plan);
        let output = run_command(&mut command, &self.ffmpeg_bin, command_timeout, true).await?;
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

    #[test]
    fn extends_timeout_for_long_scene_passes() {
        let extractor = super::FfmpegFrameExtractor {
            ffmpeg_bin: "ffmpeg".to_string(),
            ffprobe_bin: "ffprobe".to_string(),
            timeout_seconds: 300,
        };
        let plan = FrameExtractionPlan {
            pass_kind: PassKind::SceneRelevant,
            start_seconds: Some(0.0),
            end_seconds: Some(1137.0),
            fps: None,
            scale_width: 1280,
            scene_threshold: Some(0.08),
        };
        assert_eq!(extractor.command_timeout_for_plan(&plan), 750);
    }
}
