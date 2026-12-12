use std::{sync::atomic::AtomicUsize, time::Duration};

use background_job_queue::background_job::{
    AsyncBackgroundJob, JobError, JobErrorKind, ProcessResult,
};
use tokio_util::sync::CancellationToken;

pub struct FailOnce {
    pub executions: AtomicUsize,
}

#[async_trait::async_trait]
impl AsyncBackgroundJob for FailOnce {
    async fn process(
        &self,
        _payload: String,
        _cancellation_token: CancellationToken,
    ) -> ProcessResult {
        if self
            .executions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 0
        {
            return Err(JobError {
                kind: JobErrorKind::Unspecified,
                message: "The first run always failing".to_string(),
            });
        }

        Ok(())
    }

    fn cancel_duration(&self) -> Duration {
        Duration::from_millis(100)
    }
}
