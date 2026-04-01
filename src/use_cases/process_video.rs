use std::path::Path;

use tracing::info;

use crate::{
    Result,
    adapters::storage::SqliteStore,
    config::AppConfig,
    domain::{
        DetectionValidator, FrameExtractionPlan, FrameExtractor, OcrEngine, PassKind,
        VideoAssetResolver,
    },
};

pub async fn run(
    store: &SqliteStore,
    resolver: &dyn VideoAssetResolver,
    extractor: &dyn FrameExtractor,
    ocr: &dyn OcrEngine,
    validator: &DetectionValidator,
    config: &AppConfig,
    worker_id: &str,
    job_id: i64,
    video_id: i64,
) -> Result<()> {
    store
        .mark_video_processing_started(video_id, worker_id, "download_ready")
        .await?;

    let workdir = config
        .pipeline
        .temp_dir
        .join(format!("job-{job_id}-video-{video_id}"));
    tokio::fs::create_dir_all(&workdir).await?;

    let result = process_inner(
        store, resolver, extractor, ocr, validator, config, &workdir, video_id,
    )
    .await;

    if !config.pipeline.keep_temp {
        let _ = tokio::fs::remove_dir_all(&workdir).await;
    }

    result
}

async fn process_inner(
    store: &SqliteStore,
    resolver: &dyn VideoAssetResolver,
    extractor: &dyn FrameExtractor,
    ocr: &dyn OcrEngine,
    validator: &DetectionValidator,
    config: &AppConfig,
    workdir: &Path,
    video_id: i64,
) -> Result<()> {
    let video = store.get_video(video_id).await?;
    let asset = resolver.resolve(&video, &workdir.join("asset")).await?;

    let duration = extractor.probe_duration(&asset.path).await?;
    store
        .update_video_duration(video_id, duration.round() as i64)
        .await?;

    store.mark_video_stage(video_id, "frame_sampling").await?;
    let baseline_fps = config.pipeline.sampling_fps(duration);
    let baseline_frames = extractor
        .extract_frames(
            &asset.path,
            &workdir.join("sample"),
            &FrameExtractionPlan {
                pass_kind: PassKind::Baseline,
                start_seconds: Some(0.0),
                end_seconds: Some(duration),
                fps: Some(baseline_fps),
                scale_width: config.pipeline.scale_width,
                scene_threshold: None,
            },
        )
        .await?;

    let scene_frames = if config.pipeline.scene_detection_enabled {
        extractor
            .extract_frames(
                &asset.path,
                &workdir.join("scene"),
                &FrameExtractionPlan {
                    pass_kind: PassKind::SceneRelevant,
                    start_seconds: Some(0.0),
                    end_seconds: Some(duration),
                    fps: None,
                    scale_width: config.pipeline.scale_width,
                    scene_threshold: Some(config.pipeline.scene_threshold),
                },
            )
            .await?
    } else {
        vec![]
    };

    store.mark_video_stage(video_id, "ocr").await?;
    let mut detections = process_frames(
        store,
        ocr,
        validator,
        config,
        video_id,
        workdir,
        &baseline_frames,
    )
    .await?;
    detections.extend(
        process_frames(
            store,
            ocr,
            validator,
            config,
            video_id,
            workdir,
            &scene_frames,
        )
        .await?,
    );

    let suspicious_windows = validator.build_suspicious_windows(
        &detections,
        config.pipeline.dense_window_seconds,
        config.pipeline.suspicious_window_merge_seconds,
        config.pipeline.max_dense_windows,
    );

    if !suspicious_windows.is_empty() {
        store.mark_video_stage(video_id, "candidate_rescan").await?;
        for window in suspicious_windows {
            let dense_frames = extractor
                .extract_frames(
                    &asset.path,
                    &workdir.join(format!("dense-{}-{}", window.start_ms, window.end_ms)),
                    &FrameExtractionPlan {
                        pass_kind: PassKind::DenseWindow,
                        start_seconds: Some(window.start_ms as f64 / 1000.0),
                        end_seconds: Some(window.end_ms as f64 / 1000.0),
                        fps: Some(config.pipeline.dense_window_fps),
                        scale_width: config.pipeline.scale_width,
                        scene_threshold: None,
                    },
                )
                .await?;
            detections.extend(
                process_frames(
                    store,
                    ocr,
                    validator,
                    config,
                    video_id,
                    workdir,
                    &dense_frames,
                )
                .await?,
            );
        }
    }

    store.mark_video_stage(video_id, "validation").await?;
    let decisions = validator.finalize(&detections);
    for decision in decisions {
        let detection_id = store
            .upsert_detected_code(
                video_id,
                decision.candidate_id,
                &decision.raw_code,
                &decision.normalized_code,
                &decision.dedupe_code,
                &decision.format_id,
                &decision.matched_pattern,
                decision.confidence_score,
                decision.occurrence_count,
                decision.first_seen_ms,
                decision.last_seen_ms,
                decision.time_bucket,
                &decision.status,
                decision.evidence_json.clone(),
            )
            .await?;

        if config.discord.enabled
            && validator.should_notify(&decision)
            && decision.confidence_score >= config.discord.min_confidence
        {
            let dedupe_key = format!(
                "discord:{video_id}:{}:{}",
                decision.dedupe_code, decision.time_bucket
            );
            if let Some(notification_id) =
                store.queue_notification(detection_id, &dedupe_key).await?
            {
                let _ = store
                    .enqueue_job(
                        "send_notification",
                        "notification",
                        notification_id,
                        80,
                        &format!("send_notification:{notification_id}"),
                        None,
                    )
                    .await?;
            }
        }
    }

    store.mark_video_processing_completed(video_id).await?;
    info!(video_id, "video processing completed");
    Ok(())
}

async fn process_frames(
    store: &SqliteStore,
    ocr: &dyn OcrEngine,
    validator: &DetectionValidator,
    config: &AppConfig,
    video_id: i64,
    workdir: &Path,
    frames: &[crate::domain::ExtractedFrame],
) -> Result<Vec<crate::domain::validation::DetectionCandidate>> {
    let mut detections = Vec::new();

    for frame in frames {
        let candidate_id = store
            .insert_frame_candidate(
                video_id,
                frame.pass_kind.as_str(),
                frame.timestamp_ms,
                &frame.path,
                &frame.selection_reason,
            )
            .await?;
        let results = ocr
            .read_frame(frame, &workdir.join("ocr"), &config.ocr)
            .await?;
        for result in &results {
            store
                .insert_ocr_observation(
                    candidate_id,
                    &result.engine,
                    &result.variant,
                    &result.raw_text,
                    &result.normalized_text,
                    result.mean_confidence,
                    result.token_count,
                )
                .await?;
        }
        store.mark_frame_ocr_completed(candidate_id).await?;
        detections.extend(validator.baseline_candidates(
            candidate_id,
            frame.timestamp_ms,
            &results,
        ));
    }

    Ok(detections)
}
