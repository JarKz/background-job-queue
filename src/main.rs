use std::time::Duration;

use actix_web::{App, HttpServer, web};
use sea_orm::{Database, DatabaseConnection};

use crate::{background_job::JobExecutorRegistry, scheduler::Scheduler, worker::Worker};

pub mod api;
pub mod background_job;
pub mod scheduler;
pub mod worker;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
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
    web::Data::new(JobExecutorRegistry::new())
}
