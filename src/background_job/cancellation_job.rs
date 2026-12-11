use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::background_job::{AsyncBackgroundJob, JobError, JobErrorKind, ProcessResult};

pub struct CancellationJob;

#[async_trait::async_trait]
impl AsyncBackgroundJob for CancellationJob {
    async fn process(
        &self,
        _payload: String,
        cancellation_token: CancellationToken,
    ) -> ProcessResult {
        cancellation_token.cancelled().await;

        Err(JobError {
            kind: JobErrorKind::Cancelled,
            message: "The cancel has received".to_string(),
        })
    }

    fn cancel_duration(&self) -> Duration {
        Duration::from_millis(100)
    }
}
