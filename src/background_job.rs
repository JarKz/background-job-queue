use std::{collections::HashMap, sync::Arc, time::Duration};

use derive_more::Display;
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;

pub mod sleep;
pub mod always_failing;
pub mod cancellation_job;

pub type JobExecutorRegistry = HashMap<Box<str>, JobExecutor>;

pub enum JobExecutor {
    Blocking(Arc<dyn BlockingBackgroundJob>),
    Async(Arc<dyn AsyncBackgroundJob>),
}

impl JobExecutor {
    pub fn cancel_duration(&self) -> Duration {
        match self {
            JobExecutor::Blocking(blocking_background_job) => {
                blocking_background_job.cancel_duration()
            }
            JobExecutor::Async(async_background_job) => async_background_job.cancel_duration(),
        }
    }

    pub async fn execute(
        &self,
        payload: String,
        cancellation_token: CancellationToken,
    ) -> Result<(), JobExecutionError> {
        match self {
            JobExecutor::Blocking(blocking_background_job) => {
                let executor = blocking_background_job.clone();

                Ok(tokio::task::spawn_blocking(move || {
                    executor.process(payload, cancellation_token)
                })
                .await??)
            }
            JobExecutor::Async(async_background_job) => Ok(async_background_job
                .process(payload, cancellation_token)
                .await?),
        }
    }
}

#[derive(Debug, Display, thiserror::Error)]
pub enum JobExecutionError {
    JobError(#[from] JobError),
    #[display("Failed to join blocking process spawned by tokio")]
    JoinFail(#[from] JoinError),
}

pub trait BlockingBackgroundJob: Send + Sync + 'static {
    fn cancel_duration(&self) -> Duration;

    fn process(&self, payload: String, cancellation_token: CancellationToken) -> ProcessResult;
}

#[async_trait::async_trait]
pub trait AsyncBackgroundJob: Send + Sync + 'static {
    fn cancel_duration(&self) -> Duration;

    async fn process(
        &self,
        payload: String,
        cancellation_token: CancellationToken,
    ) -> ProcessResult;
}

pub type ProcessResult = Result<(), JobError>;

#[derive(Debug, Display)]
#[display("{message}: {kind}")]
pub struct JobError {
    pub kind: JobErrorKind,
    pub message: String,
}

#[derive(Debug, Display)]
pub enum JobErrorKind {
    Cancelled,
    Unspecified,
}

impl std::error::Error for JobError {}
