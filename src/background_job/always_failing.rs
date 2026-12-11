use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::background_job::{AsyncBackgroundJob, JobError, JobErrorKind, ProcessResult};

pub struct AlwaysFailing;

#[async_trait::async_trait]
impl AsyncBackgroundJob for AlwaysFailing {
    async fn process(
        &self,
        _payload: String,
        _cancellation_token: CancellationToken,
    ) -> ProcessResult {
        Err(JobError {
            kind: JobErrorKind::Unspecified,
            message: "Failed for nothing".to_string(),
        })
    }

    fn cancel_duration(&self) -> Duration {
        Duration::from_millis(5)
    }
}
