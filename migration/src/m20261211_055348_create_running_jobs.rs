use sea_orm_migration::{prelude::*, schema::*};

pub struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        "m20261211_055348_create_running_jobs"
    }
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table("job_list")
                    .add_column(integer("execution_generation").default(0))
                    .to_owned(),
            )
            .await?;

        manager
            .create_table(
                Table::create()
                    .table("running_jobs")
                    .if_not_exists()
                    .col(pk_auto("id"))
                    .col(uuid("job_id"))
                    .col(integer("generation"))
                    .col(timestamp("started_at"))
                    .col(timestamp("heartbeat_at"))
                    .col(timestamp("lease_until"))
                    .foreign_key(
                        ForeignKey::create()
                            .name("fk_job_id_on_running_jobs")
                            .from("running_jobs", "job_id")
                            .to("job_list", "id")
                            .on_delete(ForeignKeyAction::NoAction)
                            .on_update(ForeignKeyAction::NoAction),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table("job_list")
                    .drop_column("execution_generation")
                    .to_owned(),
            )
            .await?;

        manager
            .drop_table(Table::drop().table("running_jobs").to_owned())
            .await
    }
}
