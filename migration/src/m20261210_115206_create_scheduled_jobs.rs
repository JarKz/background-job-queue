use sea_orm_migration::{prelude::*, schema::*};

pub struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        "m20261210_115206_create_scheduled_jobs"
    }
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table("scheduled_jobs")
                    .col(pk_auto("id"))
                    .col(uuid_uniq("job_id"))
                    .col(timestamp("lease_until"))
                    .foreign_key(
                        ForeignKey::create()
                            .name("fk_job_id_on_scheduled_jobs")
                            .from("scheduled_jobs", "job_id")
                            .to("job_list", "id")
                            .on_update(ForeignKeyAction::NoAction)
                            .on_delete(ForeignKeyAction::NoAction),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table("scheduled_jobs").to_owned())
            .await
    }
}
