use std::{num::NonZeroU32, time::Duration};

use chrono::Utc;
use rand::RngExt;
use repository::{
    error::RepositoryError,
    job_list::{self, SelectFilter, Status},
    running_jobs,
};
use sea_orm::{
    ColumnTrait, EntityTrait, QueryFilter, TransactionTrait, UpdateResult, entity::prelude::*,
};
use tracing_subscriber::EnvFilter;

use crate::common::TestEnvironment;

mod common;

#[tokio::test]
async fn setup_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_env("SCHEDULER_LOG"))
        .init();
}

#[tokio::test]
async fn executes_job_successfully() {
    let environment = TestEnvironment::new(NonZeroU32::new(2).unwrap()).await;

    let job = environment
        .create_job(
            "sleep",
            serde_json::json!({ "milliseconds": 100 }),
            1,
            NonZeroU32::new(3).unwrap(),
        )
        .await;

    environment.scheduler.queue_jobs().await;
    let finished_job = environment.wait_for_status(job.id, Status::SUCCEEDED).await;

    assert_eq!(finished_job.attempt, 1);
}

#[tokio::test]
async fn retries_failing_job() {
    let environment = TestEnvironment::new(NonZeroU32::new(2).unwrap()).await;

    let job = environment
        .create_job(
            "fail-once",
            serde_json::json!(""),
            1,
            NonZeroU32::new(2).unwrap(),
        )
        .await;

    let pending_job = job_list::find_by_id(job.id, &**environment.db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending_job.attempt, 0);

    environment.scheduler.queue_jobs().await;

    let failed_job = environment.wait_for_status(job.id, Status::FAILED).await;
    assert_eq!(failed_job.attempt, 1);

    environment.scheduler.queue_jobs().await;

    let finished_job = environment.wait_for_status(job.id, Status::SUCCEEDED).await;
    assert_eq!(finished_job.attempt, 2);
}

#[tokio::test]
async fn cancels_running_job() {
    let environment = TestEnvironment::new(NonZeroU32::new(2).unwrap()).await;

    let job = environment
        .create_job(
            "cancellation-job",
            serde_json::json!({}),
            1,
            NonZeroU32::new(3).unwrap(),
        )
        .await;

    environment.scheduler.queue_jobs().await;

    let running_job = environment.wait_for_status(job.id, Status::RUNNING).await;
    assert_eq!(running_job.attempt, 1);

    environment
        .db
        .transaction::<_, Option<job_list::Model>, RepositoryError>(|transaction| {
            Box::pin(async move { job_list::cancel_job_by_id(job.id, transaction).await })
        })
        .await
        .unwrap();

    let cancelled_job = environment.wait_for_status(job.id, Status::CANCELLED).await;
    assert_eq!(cancelled_job.attempt, 1);
}

#[tokio::test]
async fn requeue_expired_running_job() {
    let environment = TestEnvironment::new(NonZeroU32::new(2).unwrap()).await;

    let job = environment
        .create_job(
            "cancellation-job",
            serde_json::json!({}),
            1,
            NonZeroU32::new(3).unwrap(),
        )
        .await;

    environment.scheduler.queue_jobs().await;

    let running_job = environment.wait_for_status(job.id, Status::RUNNING).await;
    assert_eq!(running_job.attempt, 1);

    let mut update_result = UpdateResult::default();
    let instant = tokio::time::Instant::now();

    while update_result.rows_affected == 0 && instant.elapsed() < Duration::from_secs(2) {
        update_result = environment
            .db
            .transaction::<_, UpdateResult, RepositoryError>(|transaction| {
                Box::pin(async move {
                    let job = job_list::find_by_id(job.id, transaction).await?.unwrap();

                    running_jobs::Entity::update_many()
                        .col_expr(
                            running_jobs::Column::LeaseUntil,
                            Expr::value(Utc::now() - Duration::from_secs(2)),
                        )
                        .filter(running_jobs::Column::JobId.eq(job.id))
                        .filter(running_jobs::Column::Generation.eq(job.execution_generation))
                        .exec(transaction)
                        .await
                        .map_err(|err| RepositoryError {
                            kind: repository::error::RepositoryErrorKind::DbError(err),
                            message: format!(
                                "Failed to explicitly expire the lease of a running job {}",
                                job.id
                            ),
                        })
                })
            })
            .await
            .unwrap();
    }

    assert_eq!(update_result.rows_affected, 1);

    let always_running_job = environment.wait_for_status(job.id, Status::RUNNING).await;
    assert_eq!(always_running_job.attempt, 1);

    environment.scheduler.requeue_expired_jobs().await.unwrap();

    let expired_running_job = environment.wait_for_status(job.id, Status::PENDING).await;
    assert_eq!(expired_running_job.attempt, 1);

    environment.scheduler.queue_jobs().await;

    let running_job = environment.wait_for_status(job.id, Status::RUNNING).await;
    assert_eq!(running_job.attempt, 2);

    environment
        .db
        .transaction::<_, Option<job_list::Model>, RepositoryError>(|transaction| {
            Box::pin(async move { job_list::cancel_job_by_id(job.id, transaction).await })
        })
        .await
        .unwrap();

    let cancelled_job = environment.wait_for_status(job.id, Status::CANCELLED).await;
    assert_eq!(cancelled_job.attempt, 2);
}

#[tokio::test]
async fn concurrent_jobs() {
    const TOTAL_JOBS: usize = 200;
    let environment = TestEnvironment::new(NonZeroU32::new(16).unwrap()).await;

    let mut rng = rand::rng();

    for _ in 0..TOTAL_JOBS {
        environment
            .create_job(
                "sleep",
                serde_json::json!({
                    "milliseconds": rng.random_range(30..=100),
                }),
                rng.random_range(job_list::PRIORITY_RANGE),
                NonZeroU32::new(3).unwrap(),
            )
            .await;
    }
            let created_jobs = job_list::find(SelectFilter::default(), &environment.db)
                .await
                .unwrap();

    assert_eq!(created_jobs.len(), TOTAL_JOBS);

    let scheduler_loop = environment.scheduler.clone().run();
    let db_checker = async {
        loop {
            let jobs = job_list::find(SelectFilter::default(), &environment.db)
                .await
                .unwrap();
            if jobs.iter().all(|job| job.status == Status::SUCCEEDED) {
                break;
            }

            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };

    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::select! {
            _ = scheduler_loop => {
                panic!("The scheduler loop should not exit early");
            }
            _ = db_checker => {}
        };
    })
    .await
    .expect("Jobs didn't finish in time");

    let jobs = job_list::find(SelectFilter::default(), &environment.db)
        .await
        .unwrap();

    assert!(
        jobs.iter()
            .all(|job| job.status == Status::SUCCEEDED && job.attempt == 1)
    )
}
