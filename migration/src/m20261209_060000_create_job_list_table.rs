use sea_orm_migration::{prelude::*, schema::*};

const AVAILABLE_STATUSES: [&str; 7] = [
    Status::PENDING,
    Status::SCHEDULED,
    Status::RUNNING,
    Status::SUCCEEDED,
    Status::FAILED,
    Status::DEAD,
    Status::CANCELLED,
];

const PRIORITY_RANGE: std::ops::Range<u32> = 0..4;

struct Status;

impl Status {
    const PENDING: &str = "pending";
    const SCHEDULED: &str = "scheduled";
    const RUNNING: &str = "running";
    const SUCCEEDED: &str = "succeeded";
    const FAILED: &str = "failed";
    const DEAD: &str = "dead";
    const CANCELLED: &str = "cancelled";
}

pub struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        "m20261209_060000_create_job_list_table"
    }
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table("job_list")
                    .if_not_exists()
                    .col(pk_uuid("id"))
                    .col(string("type"))
                    .col(timestamp("created_at"))
                    .col(string("payload"))
                    .col(integer("priority"))
                    .col(integer("attempt").default(0))
                    .col(string("status"))
                    .check(Check::named(
                        "ck_job_status",
                        Expr::col("status").is_in(AVAILABLE_STATUSES),
                    ))
                    .check(Check::named(
                        "ck_priority_range",
                        Expr::col("priority").is_in(PRIORITY_RANGE),
                    ))
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table("job_list").to_owned())
            .await
    }
}
