use std::{sync::Arc, time::Duration};

use actix_web::web;
use sea_orm::DatabaseConnection;
use tracing::{Level, event};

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
) {
    const WORKER_COUNT: usize = 4;

    let (scheduler, receiver) =
        Scheduler::new(application_state.clone(), Duration::from_millis(20));

    tokio::spawn(task_supervisor(scheduler, |scheduler| scheduler.run()));

    for _ in 0..WORKER_COUNT {
        let worker = Worker {
            application_state: application_state.clone(),
            job_executor_registry: job_executor_registry.clone(),
            queue: receiver.clone(),
        };

        tokio::spawn(task_supervisor(worker, |worker| worker.run()));
    }
}

#[tracing::instrument(
    level = Level::INFO,
    skip_all,
    name = "task_supervisor"
)]
pub async fn task_supervisor<I, R, F, E>(instance: I, run: R) -> !
where
    I: Clone + Send + 'static,
    R: Fn(I) -> F + Clone + Send + Sync + 'static,
    F: Future<Output = Result<!, E>> + Send + 'static,
    E: std::error::Error + Send + 'static,
{
    loop {
        let instance = instance.clone();
        let run = run.clone();

        match tokio::spawn(async move { run(instance).await }).await {
            Ok(Err(task_error)) => {
                event!(Level::ERROR, "A task returned an error: {task_error}")
            }
            Err(error) if error.is_panic() => {
                event!(Level::ERROR, "A task has panicked: {error}")
            }
            Err(error) => event!(Level::ERROR, "A task failed: {error}"),
        }

        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
