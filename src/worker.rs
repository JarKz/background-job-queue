use std::time::Duration;

use actix_web::web;
use async_channel::Receiver;
use chrono::Utc;
use derive_more::Display;
use repository::{
    error::RepositoryError,
    job_list::{self, JobGeneration, JobId, Status},
    running_jobs,
};
use sea_orm::{DbErr, TransactionTrait};
use tracing::{Level, event};

use crate::{
    ApplicationState,
    background_job::{JobExecutionError, JobExecutorRegistry},
};

pub struct Worker {
    pub application_state: ApplicationState,
    pub job_executor_registry: web::Data<JobExecutorRegistry>,
    pub queue: Receiver<JobId>,
}

#[derive(thiserror::Error, Debug, Display)]
pub enum WorkerError {
    #[display("The job is impossible to claim. It might be claimed by another worker.")]
    CannotClaim,
    #[display("The job {job_generation} is expired and it's impossible to use further.")]
    JobIsExpired {
        job_generation: JobGeneration,
    },
    #[display("The job {job_generation} is missing from database and cannot be executed.")]
    MissingJob {
        job_generation: JobGeneration,
    },
    #[display("A job executor is missing for type {job_type}.")]
    MissingJobExecutor {
        job_type: String,
    },
    #[display("A worker has lost the ownership of job {job_generation}")]
    JobOwnershipLost {
        job_generation: JobGeneration,
    },
    JobExecutorError(#[from] JobExecutionError),
    RepositoryError(#[from] RepositoryError),
    DatabaseError(#[from] DbErr),
}

impl Worker {
    const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

    #[tracing::instrument(
        level = Level::INFO,
        skip_all,
        name = "worker::loop"
    )]
    pub async fn run(&mut self) {
        loop {
            let job_id = match self.queue.recv().await {
                Ok(job_id) => job_id,
                Err(err) => {
                    event!(Level::ERROR, "Channel is unexpectedly closed: {err}");
                    return;
                }
            };

            let job_generation = match self.claim_job(job_id).await {
                Ok(job_generation) => job_generation,
                Err(err) => {
                    event!(Level::ERROR, "Failed to claim job {}: {err}", job_id.id);
                    continue;
                }
            };

            let execution = self.execute_job(job_generation);
            let heartbeat = self.maintain_lease(job_generation);

            tokio::select! {
                result = execution => {
                    let new_status = match result {
                        Ok(()) => {
                            Status::SUCCEEDED
                        },
                        Err(worker_error) => {
                            event!(Level::INFO, "Job {job_id} has failed: {worker_error}");
                            Status::FAILED
                        },
                    };

                    if let Err(err) = self.update_status(job_generation, new_status).await {
                        event!(Level::ERROR, "Failed to update the status of job {job_id}: {err}");
                    }
                }
                Err(worker_error) = heartbeat => {
                    event!(Level::ERROR, "{worker_error}");
                }
            }
        }
    }

    async fn claim_job(&self, job_id: JobId) -> Result<JobGeneration, WorkerError> {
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

        let job_generation: JobGeneration = job.into();

        running_jobs::create_lease(
            job_generation,
            Utc::now() + Duration::from_secs(30),
            &transaction,
        )
        .await?;

        transaction.commit().await?;
        Ok(job_generation)
    }

    async fn execute_job(&self, job_generation: JobGeneration) -> Result<(), WorkerError> {
        let Some(job) =
            job_list::find_running_job(job_generation, &**self.application_state.database).await?
        else {
            return Err(WorkerError::MissingJob { job_generation });
        };

        let Some(job_executor) = self.job_executor_registry.get(&*job.kind) else {
            return Err(WorkerError::MissingJobExecutor { job_type: job.kind });
        };

        Ok(job_executor.execute(job.payload).await?)
    }

    async fn update_status(
        &self,
        job_generation: JobGeneration,
        new_status: &str,
    ) -> Result<(), WorkerError> {
        let transaction = self.application_state.database.begin().await?;

        let delete_result =
            running_jobs::remove_by_job_generation(job_generation, &transaction).await?;

        if delete_result.rows_affected != 1 {
            transaction.rollback().await?;
            return Err(WorkerError::JobOwnershipLost { job_generation });
        }

        let update_result = job_list::update_job_status_with_generation(
            job_generation,
            [Status::RUNNING],
            new_status,
            &transaction,
        )
        .await?;

        if update_result.rows_affected != 1 {
            transaction.rollback().await?;
            return Err(WorkerError::JobOwnershipLost { job_generation });
        }

        Ok(transaction.commit().await?)
    }

    async fn maintain_lease(&self, job_generation: JobGeneration) -> Result<!, WorkerError> {
        loop {
            let update_result = running_jobs::renew_lease(
                job_generation,
                Utc::now() + Duration::from_secs(30),
                &**self.application_state.database,
            )
            .await?;

            if update_result.rows_affected != 1 {
                return Err(WorkerError::JobIsExpired { job_generation });
            }

            tokio::time::sleep(Self::HEARTBEAT_INTERVAL).await;
        }
    }
}
