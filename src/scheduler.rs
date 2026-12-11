use std::{collections::VecDeque, time::Duration};

use async_channel::{Receiver, Sender};
use chrono::Utc;
use repository::{
    job_list::{self, Job, JobId, Status},
    running_jobs, scheduled_jobs,
};
use sea_orm::TransactionTrait;
use tracing::{Level, event};

use crate::ApplicationState;

#[derive(Debug)]
pub struct Scheduler {
    application_state: ApplicationState,
    queue: Sender<JobId>,
    interval: Duration,
}

impl Scheduler {
    pub fn new(application_state: ApplicationState, interval: Duration) -> (Self, Receiver<JobId>) {
        let (sender, receiver) = async_channel::bounded(100);

        (
            Self {
                application_state,
                queue: sender,
                interval,
            },
            receiver,
        )
    }

    #[tracing::instrument(
        level = Level::INFO,
        skip_all,
        name = "scheduler::loop"
    )]
    pub async fn run(&mut self) {
        loop {
            self.requeue_expired_jobs().await;

            if self.queue.len()
                < self
                    .queue
                    .capacity()
                    .expect("The channel is expected to be bounded")
                    / 2
            {
                self.queue_jobs().await;
            }

            tokio::time::sleep(self.interval).await;
        }
    }

    #[tracing::instrument(
        level = Level::INFO,
        skip_all,
        name = "scheduler::requeue_expired_jobs"
    )]
    async fn requeue_expired_jobs(&mut self) {
        let transaction = match self.application_state.database.begin().await {
            Ok(transaction) => transaction,
            Err(err) => {
                event!(Level::ERROR, "Failed to start a transaction: {err}");
                return;
            }
        };

        if let Err(err) = running_jobs::remove_obsolete_entries(&transaction).await {
            event!(
                Level::ERROR,
                "Failed to remove obsolete entries from running_jobs table: {err}"
            );
            return;
        }

        let requeued_running_jobs = match job_list::requeue_expired_running_jobs(&transaction).await
        {
            Ok(requeued_jobs) => {
                if !requeued_jobs.is_empty() {
                    event!(
                        Level::INFO,
                        "Successfully requeued {} expired running jobs.",
                        requeued_jobs.len()
                    );
                }

                requeued_jobs
            }
            Err(err) => {
                event!(
                    Level::ERROR,
                    "Failed to requeue expired running jobs: {err}"
                );
                return;
            }
        };

        if !requeued_running_jobs.is_empty()
            && let Err(err) = running_jobs::remove_by_job_generations(
                requeued_running_jobs.into_iter().map(|job| job.into()),
                &transaction,
            )
            .await
        {
            event!(
                Level::ERROR,
                "Failed to remove obsolete running job leases: {err}"
            );
            return;
        }

        let requeued_scheduled_jobs =
            match job_list::requeue_expired_scheduled_jobs(&transaction).await {
                Ok(requeued_jobs) => {
                    if !requeued_jobs.is_empty() {
                        event!(
                            Level::INFO,
                            "Successfully requeued {} expired scheduled jobs.",
                            requeued_jobs.len()
                        );
                    }

                    requeued_jobs
                }
                Err(err) => {
                    event!(
                        Level::ERROR,
                        "Failed to requeue expired scheduled jobs: {err}"
                    );
                    return;
                }
            };

        if !requeued_scheduled_jobs.is_empty()
            && let Err(err) = scheduled_jobs::remove_by_job_ids(
                requeued_scheduled_jobs.into_iter().map(|job| job.id),
                &transaction,
            )
            .await
        {
            event!(
                Level::ERROR,
                "Failed to remove obsolete scheduled jobs: {err}"
            );
            return;
        }

        if let Err(err) = transaction.commit().await {
            event!(Level::ERROR, "Failed to commit the transaction: {err}");
        }
    }

    #[tracing::instrument(
        level = Level::INFO,
        skip_all,
        name = "scheduler::queue_jobs"
    )]
    async fn queue_jobs(&mut self) {
        let transaction = match self.application_state.database.begin().await {
            Ok(transaction) => transaction,
            Err(err) => {
                event!(Level::ERROR, "Failed to begin a transaction: {err}");
                return;
            }
        };

        let jobs = match job_list::find_pending_and_failed_jobs(
            (self
                .queue
                .capacity()
                .expect("The channel is expected to be bounded")
                - self.queue.len()) as _,
            &transaction,
        )
        .await
        {
            Ok(jobs) => jobs,
            Err(err) => {
                event!(Level::ERROR, "Failed to get pending and failed jobs: {err}");
                return;
            }
        };

        if jobs.is_empty() {
            return;
        }

        match job_list::update_job_statuses(
            jobs.iter().map(|job| job.id),
            [Status::PENDING, Status::FAILED],
            Status::SCHEDULED,
            &transaction,
        )
        .await
        {
            Ok(result) => {
                if result.rows_affected as usize != jobs.len() {
                    if let Err(err) = transaction.rollback().await {
                        event!(
                            Level::ERROR,
                            "Failed to rollback update job statuses: {err}"
                        );
                    }

                    return;
                }
            }
            Err(err) => {
                event!(
                    Level::ERROR,
                    "Failed to set {} status on pending jobs: {err}",
                    Status::SCHEDULED
                );
                return;
            }
        }

        if let Err(err) = scheduled_jobs::update_list(
            jobs.iter().map(|job| job.id),
            Utc::now() + Duration::from_mins(1),
            &transaction,
        )
        .await
        {
            event!(
                Level::ERROR,
                "Failed to update the list of scheduled jobs: {err}"
            );
            return;
        }

        if let Err(err) = transaction.commit().await {
            event!(
                Level::ERROR,
                "Failed to perform operations over jobs in one transaction: {err}"
            );
            return;
        }

        let mut queues: [VecDeque<Job>; job_list::priority_range_size()] =
            std::array::from_fn(|_| VecDeque::new());

        for job in jobs {
            queues[job.priority as usize].push_back(job);
        }

        let max_weight = job_list::PRIORITY_WEIGHTS
            .iter()
            .copied()
            .max()
            .unwrap_or_default();

        'outer: for round in 1..=max_weight {
            for priority in job_list::PRIORITY_RANGE {
                if job_list::PRIORITY_WEIGHTS[priority as usize] < round {
                    continue;
                }

                let Some(job) = queues[priority as usize].pop_front() else {
                    continue;
                };

                if let Err(err) = self.queue.send(job.as_id()).await {
                    event!(Level::ERROR, "Failed to send a job ID ({}): {err}", job.id);

                    queues[priority as usize].push_front(job);
                    break 'outer;
                }
            }
        }

        if queues.iter().any(|queue| !queue.is_empty()) {
            event!(
                Level::INFO,
                "Resetting unsended job statuses to {}",
                Status::PENDING
            );

            let transaction = match self.application_state.database.begin().await {
                Ok(transaction) => transaction,
                Err(err) => {
                    event!(Level::ERROR, "Failet to create a transaction: {err}");
                    return;
                }
            };

            let job_identifiers = queues
                .iter()
                .flatten()
                .map(|job| job.id)
                .collect::<Vec<_>>();

            if let Err(err) = job_list::update_job_statuses(
                job_identifiers.iter().copied(),
                [Status::SCHEDULED],
                Status::PENDING,
                &transaction,
            )
            .await
            {
                event!(
                    Level::ERROR,
                    "Failed to reset unsended job statuses to {} for jobs {job_identifiers:?}: {err}",
                    Status::PENDING,
                );
                return;
            }

            if let Err(err) =
                scheduled_jobs::remove_by_job_ids(job_identifiers.iter().copied(), &transaction)
                    .await
            {
                event!(
                    Level::ERROR,
                    "Failed to remove obsolete scheduled jobs {job_identifiers:?}: {err}",
                );
                return;
            }

            if let Err(err) = transaction.commit().await {
                event!(
                    Level::ERROR,
                    "Failed to commit a transaction of removal obsolete scheduled jobs and returning to pending status: {err}"
                );
            }
        }
    }
}
