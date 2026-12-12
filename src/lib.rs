use std::{sync::Arc, time::Duration};

use actix_web::web;
use sea_orm::DatabaseConnection;

use crate::{
    background_job::{
        JobExecutor, JobExecutorRegistry, always_failing::AlwaysFailing,
        cancellation_job::CancellationJob, sleep::Sleep,
    },
    scheduler::Scheduler,
    worker::Worker,
};

pub mod background_job;
pub mod scheduler;
pub mod worker;

pub fn setup_job_registry() -> JobExecutorRegistry {
    JobExecutorRegistry::from([
        ("sleep".into(), JobExecutor::Async(Arc::new(Sleep))),
        (
            "always-failing".into(),
            JobExecutor::Async(Arc::new(AlwaysFailing)),
        ),
        (
            "cancellation-job".into(),
            JobExecutor::Async(Arc::new(CancellationJob)),
        ),
    ])
}

#[derive(Debug, Clone)]
pub struct ApplicationState {
    pub database: web::Data<DatabaseConnection>,
}

pub async fn setup_workers(
    application_state: ApplicationState,
    job_executor_registry: web::Data<JobExecutorRegistry>,
) -> Vec<tokio::task::JoinHandle<()>> {
    const WORKER_COUNT: usize = 4;

    let (mut scheduler, receiver) =
        Scheduler::new(application_state.clone(), Duration::from_millis(20));

    let mut tasks = vec![];

    tasks.push(tokio::spawn(async move { scheduler.run().await }));

    for _ in 0..WORKER_COUNT {
        let mut worker = Worker {
            application_state: application_state.clone(),
            job_executor_registry: job_executor_registry.clone(),
            queue: receiver.clone(),
        };

        tasks.push(tokio::spawn(async move { worker.run().await }));
    }

    tasks
}
