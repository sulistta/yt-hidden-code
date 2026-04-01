use tracing::{error, info};

use crate::{
    Result,
    adapters::storage::SqliteStore,
    config::AppConfig,
    domain::{
        DetectionValidator, FrameExtractor, NotificationSender, OcrEngine, VideoAssetResolver,
    },
    use_cases::{notify, process_video},
};

pub async fn run_pending(
    store: &SqliteStore,
    resolver: &dyn VideoAssetResolver,
    extractor: &dyn FrameExtractor,
    ocr: &dyn OcrEngine,
    notifier: &dyn NotificationSender,
    validator: &DetectionValidator,
    config: &AppConfig,
    worker_id: &str,
    limit: usize,
) -> Result<usize> {
    let mut processed = 0usize;

    while processed < limit {
        let Some(job) = store
            .claim_next_job(worker_id, config.service.lease_seconds)
            .await?
        else {
            break;
        };

        let execution = match job.job_type.as_str() {
            "process_video" => {
                process_video::run(
                    store,
                    resolver,
                    extractor,
                    ocr,
                    validator,
                    config,
                    worker_id,
                    job.id,
                    job.entity_id,
                )
                .await
            }
            "send_notification" => {
                notify::deliver(store, notifier, &config.discord, job.entity_id).await
            }
            other => {
                error!(job_id = job.id, job_type = other, "unknown job type");
                Ok(())
            }
        };

        match execution {
            Ok(()) => {
                store.complete_job(job.id).await?;
                processed += 1;
            }
            Err(error) => {
                let retry_at = if error.retryable() {
                    store
                        .retry_or_dead_letter_job(
                            &job,
                            &error.to_string(),
                            config.service.retry_base_seconds,
                            config.service.retry_max_seconds,
                        )
                        .await?
                } else {
                    store.dead_letter_job(&job, &error.to_string()).await?;
                    None
                };

                if job.job_type == "process_video" {
                    match retry_at {
                        Some(retry_at) if error.retryable() => {
                            store
                                .mark_video_processing_retry_current(
                                    job.entity_id,
                                    &error.to_string(),
                                    retry_at,
                                )
                                .await?;
                        }
                        _ => {
                            store
                                .mark_video_processing_failed_current(
                                    job.entity_id,
                                    &error.to_string(),
                                )
                                .await?;
                        }
                    }
                } else if job.job_type == "send_notification" {
                    store
                        .mark_notification_retry(
                            job.entity_id,
                            &error.to_string(),
                            retry_at,
                            retry_at.is_none(),
                        )
                        .await?;
                }

                error!(job_id = job.id, job_type = job.job_type, error = %error, "job execution failed");
                processed += 1;
            }
        }
    }

    info!(processed, "job worker batch finished");
    Ok(processed)
}
