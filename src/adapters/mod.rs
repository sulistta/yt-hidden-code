pub mod discord;
pub mod ocr;
pub mod storage;
pub mod tools;
pub mod video;
pub mod youtube;

use std::process::Output;

use tokio::{
    process::Command,
    time::{Duration, timeout},
};

use crate::{Result, error::AppError};

pub(crate) async fn run_command(
    command: &mut Command,
    tool: &str,
    timeout_seconds: u64,
    retryable: bool,
) -> Result<Output> {
    let rendered = format!("{command:?}");
    let output = timeout(Duration::from_secs(timeout_seconds), command.output())
        .await
        .map_err(|_| AppError::ExternalTool {
            tool: tool.to_string(),
            message: format!("timed out after {timeout_seconds}s while running {rendered}"),
            retryable,
        })?
        .map_err(AppError::Io)?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(AppError::ExternalTool {
            tool: tool.to_string(),
            message: if stderr.is_empty() {
                format!("command `{rendered}` exited with status {}", output.status)
            } else {
                format!("{rendered}: {stderr}")
            },
            retryable,
        });
    }

    Ok(output)
}
