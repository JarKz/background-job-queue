use std::time::Duration;

use actix_web::web;
use async_channel::Receiver;
use chrono::Utc;
use derive_more::Display;
use repository::{
    error::RepositoryError,
    job_list::{self, ClaimedJob, JobId, Status},
    running_jobs,
};
use sea_orm::{DbErr, TransactionTrait};
use tokio_util::sync::CancellationToken;
use tracing::{Level, event};

use crate::{
    ApplicationState,
    background_job::{JobErrorKind, JobExecutionError, JobExecutor, JobExecutorRegistry},
};

#[derive(Clone)]
pub struct Worker {
    pub application_state: ApplicationState,
    pub job_executor_registry: web::Data<JobExecutorRegistry>,
    pub queue: Receiver<JobId>,
}

#[derive(thiserror::Error, Debug, Display)]
pub enum WorkerError {
    #[display("The receiver channel has unexpectedly closed")]
    ChannelClosed,
    #[display("The job is impossible to claim. It might be claimed by another worker.")]
    CannotClaim,
    #[display("The job {claimed_job} is expired and it's impossible to use further.")]
    JobIsExpired {
        claimed_job: ClaimedJob,
    },
    #[display("The job {claimed_job} is missing from database and cannot be executed.")]
    MissingJob {
        claimed_job: ClaimedJob,
    },
    #[display("A job executor is missing for type {job_type}.")]
    MissingJobExecutor {
        job_type: String,
    },
    #[display("A worker has lost the ownership of job {claimed_job}")]
    JobOwnershipLost {
        claimed_job: ClaimedJob,
    },
    JobExecutionError(#[from] JobExecutionError),
    RepositoryError(#[from] RepositoryError),
    DatabaseError(#[from] DbErr),
}

impl Worker {
    const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
    const CHECK_CANCELLATION_INTERVAL: Duration = Duration::from_secs(1);

    #[tracing::instrument(
        level = Level::INFO,
        skip_all,
        name = "worker::loop"
    )]
    pub async fn run(self) -> Result<!, WorkerError> {
        loop {
            let job_id = match self.queue.recv().await {
                Ok(job_id) => job_id,
                Err(err) => {
                    event!(Level::ERROR, "Channel is unexpectedly closed: {err}");
                    return Err(WorkerError::ChannelClosed);
                }
            };

            let claimed_job = match self.claim_job(job_id).await {
                Ok(claimed_job) => claimed_job,
                Err(err) => {
                    event!(Level::ERROR, "Failed to claim job {}: {err}", job_id.id);
                    continue;
                }
            };

            let (model, executor) = match self.get_job_executor(claimed_job).await {
                Ok((model, executor)) => (model, executor),
                Err(worker_error) => {
                    event!(Level::ERROR, "{worker_error}");
                    continue;
                }
            };

            let cancellation_token = CancellationToken::new();
            let execution = self.execute_job(model, executor, cancellation_token.clone());

            tokio::pin!(execution);

            tokio::select! {
                biased;

                result = &mut execution => {
                    self.handle_execution_result(result, claimed_job, false).await;
                }
                Err(worker_error) = self.maintain_lease(claimed_job) => {
                    event!(Level::ERROR, "{worker_error}");

                    cancellation_token.cancel();
                    let _ = execution.await;
                }
                cancellation_result = self.monitor_cancellation(claimed_job) => {
                    match cancellation_result {
                        Ok(()) => {
                            cancellation_token.cancel();

                            match running_jobs::renew_lease(
                                claimed_job,
                                Utc::now() + executor.cancel_duration(),
                                &**self.application_state.database,
                            )
                            .await {
                                Ok(update_result) => {
                                    if update_result.rows_affected != 1 {
                                        event!(Level::ERROR, "{}", WorkerError::JobIsExpired { claimed_job });
                                        let _ = execution.await;
                                    } else {
                                        self.handle_execution_result(execution.await, claimed_job, true).await;
                                    }
                                },
                                Err(err) => {
                                    event!(Level::ERROR, "{err}");
                                    let _ = execution.await;
                                }
                            }

                        }
                        Err(err) => {
                            event!(Level::ERROR, "{err}");
                            cancellation_token.cancel();
                            let _ = execution.await;
                        }
                    }
                }
            }
        }
    }

    async fn claim_job(&self, job_id: JobId) -> Result<ClaimedJob, WorkerError> {
        let transaction = self.application_state.database.begin().await?;

        let mut update_result = job_list::claim_job(job_id, &transaction).await?;

        if update_result.len() != 1 {
            transaction.rollback().await?;
            return Err(WorkerError::CannotClaim);
        }

        let Some(job) = update_result.pop() else {
            transaction.rollback().await?;
            return Err(WorkerError::CannotClaim);
        };

        let claimed_job: ClaimedJob = job.into();

        running_jobs::create_lease(
            claimed_job,
            Utc::now() + Duration::from_secs(30),
            &transaction,
        )
        .await?;

        transaction.commit().await?;
        Ok(claimed_job)
    }

    async fn get_job_executor(
        &self,
        claimed_job: ClaimedJob,
    ) -> Result<(job_list::Model, &JobExecutor), WorkerError> {
        let Some(job) =
            job_list::find_running_job(claimed_job, &**self.application_state.database).await?
        else {
            return Err(WorkerError::MissingJob { claimed_job });
        };

        let Some(job_executor) = self.job_executor_registry.get(&*job.kind) else {
            return Err(WorkerError::MissingJobExecutor { job_type: job.kind });
        };

        Ok((job, job_executor))
    }

    async fn execute_job(
        &self,
        job: job_list::Model,
        executor: &JobExecutor,
        cancellation_token: CancellationToken,
    ) -> Result<(), JobExecutionError> {
        executor.execute(job.payload, cancellation_token).await
    }

    async fn handle_execution_result(
        &self,
        result: Result<(), JobExecutionError>,
        claimed_job: ClaimedJob,
        has_cancelled: bool,
    ) {
        let new_status = match result {
            Ok(()) => Status::SUCCEEDED,
            Err(execution_error) => {
                let mut status = match execution_error {
                    JobExecutionError::JobError(ref job_error) => match job_error.kind {
                        JobErrorKind::Cancelled => Status::CANCELLED,
                        _ => Status::FAILED,
                    },
                    _ => Status::FAILED,
                };

                if status == Status::FAILED && has_cancelled {
                    status = Status::CANCELLED;
                }

                event!(
                    Level::INFO,
                    "Job {} has failed: {execution_error}",
                    claimed_job.job_id
                );
                if claimed_job.attempt >= claimed_job.max_attempts {
                    Status::DEAD
                } else {
                    status
                }
            }
        };

        if let Err(err) = self.update_status(claimed_job, new_status).await {
            event!(
                Level::ERROR,
                "Failed to update the status of job {}: {err}",
                claimed_job.job_id
            );
        }
    }

    async fn update_status(
        &self,
        claimed_job: ClaimedJob,
        new_status: &str,
    ) -> Result<(), WorkerError> {
        let transaction = self.application_state.database.begin().await?;

        let delete_result = running_jobs::remove_by_claimed_job(claimed_job, &transaction).await?;

        if delete_result.rows_affected != 1 {
            transaction.rollback().await?;
            return Err(WorkerError::JobOwnershipLost { claimed_job });
        }

        let update_result = job_list::update_claimed_job_status(
            claimed_job,
            [Status::RUNNING],
            new_status,
            &transaction,
        )
        .await?;

        if update_result.rows_affected != 1 {
            transaction.rollback().await?;
            return Err(WorkerError::JobOwnershipLost { claimed_job });
        }

        Ok(transaction.commit().await?)
    }

    async fn maintain_lease(&self, claimed_job: ClaimedJob) -> Result<!, WorkerError> {
        loop {
            let update_result = running_jobs::renew_lease(
                claimed_job,
                Utc::now() + Duration::from_secs(30),
                &**self.application_state.database,
            )
            .await?;

            if update_result.rows_affected != 1 {
                return Err(WorkerError::JobIsExpired { claimed_job });
            }

            tokio::time::sleep(Self::HEARTBEAT_INTERVAL).await;
        }
    }

    async fn monitor_cancellation(&self, claimed_job: ClaimedJob) -> Result<(), WorkerError> {
        loop {
            if job_list::has_cancellation_requested(claimed_job, &**self.application_state.database)
                .await?
            {
                return Ok(());
            }

            tokio::time::sleep(Self::CHECK_CANCELLATION_INTERVAL).await;
        }
    }
}
