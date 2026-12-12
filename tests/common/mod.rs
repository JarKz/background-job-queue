use std::{
    num::NonZeroU32,
    sync::{Arc, atomic::AtomicUsize},
    time::{Duration, Instant},
};

use actix_web::web;
use async_channel::Receiver;
use background_job_queue::{
    ApplicationState,
    background_job::{JobExecutor, JobExecutorRegistry},
    scheduler::Scheduler,
    setup_job_registry,
    worker::{Worker, WorkerError},
};
use migration::MigratorTrait;
use repository::job_list::{self, JobId};
use sea_orm::{Database, DatabaseConnection, prelude::Uuid};
use tempfile::TempDir;
use tokio::{task::JoinHandle, time::sleep};

use crate::common::test_background_jobs::FailOnce;

pub mod test_background_jobs;

pub struct TestEnvironment {
    pub db: web::Data<DatabaseConnection>,
    pub scheduler: Scheduler,
    _directory: TempDir,
    tasks: Vec<JoinHandle<Result<!, WorkerError>>>,
}

impl TestEnvironment {
    pub async fn new(worker_count: NonZeroU32) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("test.db");

        let database_url = format!("sqlite://{}?mode=rwc", database_path.display());

        let connection = Database::connect(database_url).await.unwrap();

        migration::Migrator::up(&connection, None).await.unwrap();

        let db = web::Data::new(connection);

        let application_state = ApplicationState {
            database: db.clone(),
        };

        let mut registry = setup_job_registry();
        registry.extend([(
            "fail-once".into(),
            JobExecutor::Async(Arc::new(FailOnce {
                executions: AtomicUsize::new(0),
            })),
        )]);

        let (scheduler, receiver) =
            Scheduler::new(application_state.clone(), Duration::from_millis(20));
        let tasks = Self::spawn_workers(
            worker_count,
            application_state,
            web::Data::new(registry),
            receiver,
        )
        .await;

        Self {
            db,
            _directory: directory,
            scheduler,
            tasks,
        }
    }

    async fn spawn_workers(
        worker_count: NonZeroU32,
        application_state: ApplicationState,
        job_executor_registry: web::Data<JobExecutorRegistry>,
        receiver: Receiver<JobId>,
    ) -> Vec<tokio::task::JoinHandle<Result<!, WorkerError>>> {
        let mut tasks = vec![];

        for _ in 0..worker_count.get() {
            let worker = Worker {
                application_state: application_state.clone(),
                job_executor_registry: job_executor_registry.clone(),
                queue: receiver.clone(),
            };

            tasks.push(tokio::spawn(async move { worker.run().await }));
        }

        tasks
    }

    pub async fn create_job(
        &self,
        kind: &str,
        payload: serde_json::Value,
        priority: u32,
        max_attempts: NonZeroU32,
    ) -> job_list::Model {
        job_list::create(
            job_list::Data {
                kind: kind.into(),
                payload: serde_json::to_string(&payload).unwrap(),
                priority,
                max_attempts,
            },
            &self.db,
        )
        .await
        .unwrap()
    }

    pub async fn wait_for_status(&self, job_id: Uuid, expected_status: &str) -> job_list::Model {
        const TIMEOUT: Duration = Duration::from_secs(10);
        const POLL_INTERVAL: Duration = Duration::from_millis(20);

        let deadline = Instant::now() + TIMEOUT;

        loop {
            let job = job_list::find_by_id(job_id, &**self.db)
                .await
                .unwrap()
                .expect("Job disappeared from database");

            if job.status == expected_status {
                return job;
            }

            assert!(
                Instant::now() < deadline,
                "Job {job_id} did not reach status {expected_status:?}. \
             Current status: {:?}",
                job.status
            );

            sleep(POLL_INTERVAL).await;
        }
    }
}

impl Drop for TestEnvironment {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}
