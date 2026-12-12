use actix_web::{App, HttpServer, web};
use background_job_queue::{ApplicationState, setup_job_registry, setup_workers};
use sea_orm::Database;
use tracing_subscriber::EnvFilter;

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

    let job_executor_registry = web::Data::new(setup_job_registry());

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
