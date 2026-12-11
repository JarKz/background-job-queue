use std::{sync::Arc, time::Duration};

use actix_web::{App, HttpServer, web};
use sea_orm::{Database, DatabaseConnection};
use tracing_subscriber::EnvFilter;

use crate::{
    background_job::{
        JobExecutor, JobExecutorRegistry, always_failing::AlwaysFailing,
        cancellation_job::CancellationJob, sleep::Sleep,
    },
    scheduler::Scheduler,
    worker::Worker,
};

pub mod api;
pub mod background_job;
pub mod scheduler;
pub mod worker;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_env("SCHEDULER_LOG"))
        .init();

    let database = web::Data::new(
        Database::connect("sqlite:./test.db")
            .await
            .expect("The database should be set."),
    );

    let job_executor_registry = setup_job_registry();

    setup_workers(
        ApplicationState {
            database: database.clone(),
        },
        job_executor_registry.clone(),
    )
    .await;

    HttpServer::new(move || {
        App::new()
            .app_data(database.clone())
            .app_data(job_executor_registry.clone())
            .service(api::scope())
    })
    .bind(("127.0.0.1", 8080))?
    .run()
    .await
}

#[derive(Debug, Clone)]
pub struct ApplicationState {
    pub database: web::Data<DatabaseConnection>,
}

async fn setup_workers(
    application_state: ApplicationState,
    job_executor_registry: web::Data<JobExecutorRegistry>,
) {
    const WORKER_COUNT: usize = 4;

    let (mut scheduler, receiver) =
        Scheduler::new(application_state.clone(), Duration::from_millis(20));

    tokio::spawn(async move { scheduler.run().await });

    for _ in 0..WORKER_COUNT {
        let mut worker = Worker {
            application_state: application_state.clone(),
            job_executor_registry: job_executor_registry.clone(),
            queue: receiver.clone(),
        };

        tokio::spawn(async move { worker.run().await });
    }
}

fn setup_job_registry() -> web::Data<JobExecutorRegistry> {
    web::Data::new(JobExecutorRegistry::from([
        ("sleep".into(), JobExecutor::Async(Arc::new(Sleep))),
        (
            "always-failing".into(),
            JobExecutor::Async(Arc::new(AlwaysFailing)),
        ),
        (
            "cancellation-job".into(),
            JobExecutor::Async(Arc::new(CancellationJob)),
        ),
    ]))
}
