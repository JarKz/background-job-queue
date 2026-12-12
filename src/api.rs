use std::num::NonZeroU32;

use actix_web::{HttpResponse, Responder, Scope, get, post, web};
use chrono::Utc;
use repository::{
    error::RepositoryError,
    job_list::{self, Status},
};
use sea_orm::{
    DatabaseConnection, TransactionTrait, entity::prelude::DateTimeUtc, sqlx::types::Uuid,
};
use serde::Deserialize;
use tracing::{Level, event};

use crate::background_job::JobExecutorRegistry;

pub fn scope() -> Scope {
    web::scope("/api")
        .service(add_job)
        .service(find_jobs)
        .service(find_job_by_id)
        .service(find_job_status_by_id)
        .service(cancel_job)
        .service(get_status_statistic)
}

fn convert_repository_error(err: RepositoryError) -> HttpResponse {
    match err.kind {
        repository::error::RepositoryErrorKind::InvalidValue { column } => {
            HttpResponse::BadRequest().body(format!("Invalid value on {column}."))
        }
        repository::error::RepositoryErrorKind::DbError(_) => {
            HttpResponse::InternalServerError().body("Failed to perform an operation, try later.")
        }
    }
}

#[derive(Deserialize)]
struct AddJobRequest {
    #[serde(rename = "type")]
    kind: String,
    payload: serde_json::Value,
    priority: u32,
    max_attempts: NonZeroU32,
    run_at: Option<DateTimeUtc>,
}

#[post("/jobs")]
#[tracing::instrument(
    level = Level::INFO,
    skip_all,
    name = "api::add_job"
)]
async fn add_job(
    request: web::Json<AddJobRequest>,
    job_executor_registry: web::Data<JobExecutorRegistry>,
    db: web::Data<DatabaseConnection>,
) -> impl Responder {
    if !job_list::PRIORITY_RANGE.contains(&request.priority) {
        return HttpResponse::BadRequest().body(format!(
            "The priority should be between {} and {} (non-inclusive).",
            job_list::PRIORITY_RANGE.start,
            job_list::PRIORITY_RANGE.end
        ));
    }

    if request.run_at.is_some_and(|run_at| Utc::now() > run_at) {
        return HttpResponse::BadRequest()
            .body("The `run_at` field should have a future datetime, not the past.");
    }

    if !job_executor_registry.contains_key(&*request.kind) {
        return HttpResponse::BadRequest()
            .body(format!("The job type {} is unknown.", request.kind));
    }

    let model = match job_list::create(
        job_list::Data {
            kind: request.kind.clone(),
            payload: serde_json::to_string(&request.payload).unwrap(),
            priority: request.priority,
            max_attempts: request.max_attempts,
            run_at: request.run_at,
        },
        &db,
    )
    .await
    {
        Ok(model) => model,
        Err(err) => {
            event!(Level::ERROR, "{err}");
            return convert_repository_error(err);
        }
    };

    event!(Level::INFO, "Created a job with id {}", model.id);
    HttpResponse::Accepted().json(model)
}

#[derive(Deserialize)]
struct JobQueryFilter {
    created_since: Option<DateTimeUtc>,
    created_before: Option<DateTimeUtc>,

    with_statuses: Option<Vec<String>>,
    with_priorities: Option<Vec<u32>>,
}

impl From<JobQueryFilter> for job_list::SelectFilter {
    fn from(value: JobQueryFilter) -> Self {
        Self {
            created_since: value.created_since,
            created_before: value.created_before,

            with_statuses: value.with_statuses,
            with_priorities: value.with_priorities,
        }
    }
}

#[get("/jobs")]
#[tracing::instrument(
    level = Level::INFO,
    skip_all,
    name = "api::find_jobs"
)]
async fn find_jobs(
    filter: web::Query<JobQueryFilter>,
    db: web::Data<DatabaseConnection>,
) -> impl Responder {
    match job_list::find(filter.0.into(), &db).await {
        Ok(models) => HttpResponse::Ok().json(models),
        Err(err) => {
            event!(Level::ERROR, "{err}");
            convert_repository_error(err)
        }
    }
}

#[get("/jobs/{id}")]
#[tracing::instrument(
    level = Level::INFO,
    skip_all,
    name = "api::find_job_by_id"
)]
async fn find_job_by_id(id: web::Path<Uuid>, db: web::Data<DatabaseConnection>) -> impl Responder {
    match job_list::find_by_id(*id, &**db).await {
        Ok(Some(model)) => HttpResponse::Found().json(model),
        Ok(None) => HttpResponse::NotFound().body("The requested job doesn't exist."),
        Err(err) => {
            event!(Level::ERROR, "{err}");
            convert_repository_error(err)
        }
    }
}

#[get("/jobs/{id}/status")]
#[tracing::instrument(
    level = Level::INFO,
    skip_all,
    name = "api::find_job_status_by_id"
)]
async fn find_job_status_by_id(
    id: web::Path<Uuid>,
    db: web::Data<DatabaseConnection>,
) -> impl Responder {
    match job_list::find_by_id(*id, &**db).await {
        Ok(Some(model)) => HttpResponse::Found().body(model.status),
        Ok(None) => HttpResponse::NotFound().body("The requested job doesn't exist."),
        Err(err) => {
            event!(Level::ERROR, "{err}");
            convert_repository_error(err)
        }
    }
}

#[post("/jobs/{id}/cancel")]
#[tracing::instrument(
    level = Level::INFO,
    skip_all,
    name = "api::cancel_job"
)]
async fn cancel_job(job_id: web::Path<Uuid>, db: web::Data<DatabaseConnection>) -> impl Responder {
    let transaction = match db.begin().await {
        Ok(transaction) => transaction,
        Err(err) => {
            event!(Level::ERROR, "{err}");
            return HttpResponse::InternalServerError()
                .body("Failed to perform an operation, try later.");
        }
    };

    match job_list::cancel_job_by_id(job_id.into_inner(), &transaction).await {
        Ok(job) => {
            if let Err(err) = transaction.commit().await {
                event!(Level::ERROR, "{err}");
                return HttpResponse::InternalServerError()
                    .body("Failed to perform an operation, try later");
            }

            if let Some(model) = job {
                if model.status == Status::RUNNING {
                    HttpResponse::Accepted().body("The cancellation is accepted")
                } else {
                    HttpResponse::Ok().body("The job has cancelled")
                }
            } else {
                HttpResponse::NotFound()
                    .body("The job either is missing or is already finished/cancelled")
            }
        }
        Err(err) => {
            event!(Level::ERROR, "{err}");
            convert_repository_error(err)
        }
    }
}

#[get("/status-statistics")]
#[tracing::instrument(
    level = Level::INFO,
    skip_all,
    name = "api::get_status_statistic"
)]
async fn get_status_statistic(db: web::Data<DatabaseConnection>) -> impl Responder {
    match job_list::status_statistics(&**db).await {
        Ok(job_statistics) => HttpResponse::Ok().json(job_statistics),
        Err(err) => {
            event!(Level::ERROR, "{err}");
            convert_repository_error(err)
        }
    }
}
