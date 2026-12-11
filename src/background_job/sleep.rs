use std::time::Duration;

use serde::Deserialize;
use tracing::Level;

use crate::background_job::{AsyncBackgroundJob, JobError, JobErrorKind, ProcessResult};

#[derive(Deserialize)]
struct SleepPayload {
    milliseconds: u32,
}

pub struct Sleep;

#[async_trait::async_trait]
impl AsyncBackgroundJob for Sleep {
    #[tracing::instrument(
        level = Level::INFO
        skip_all,
        name = "background_job::sleep"
    )]
    async fn process(
        &self,
        payload: String,
        cancellation_token: tokio_util::sync::CancellationToken,
    ) -> ProcessResult {
        let instant = tokio::time::Instant::now();
        let sleep_payload: SleepPayload = serde_json::from_str(&payload).map_err(|_| JobError {
            kind: JobErrorKind::Unspecified,
            message: "Failed to deserialize payload".to_string(),
        })?;

        loop {
            if cancellation_token.is_cancelled() {
                return Err(JobError {
                    kind: JobErrorKind::Cancelled,
                    message: "The sleep has cancelled".to_string(),
                });
            }

            let remaining =
                sleep_payload.milliseconds as f64 - instant.elapsed().as_millis() as f64;

            if remaining < 0.0 {
                break;
            }

            tokio::time::sleep(Duration::from_millis(std::cmp::min(100, remaining as u64))).await;
        }

        Ok(())
    }

    fn cancel_duration(&self) -> std::time::Duration {
        Duration::from_millis(500)
    }
}
