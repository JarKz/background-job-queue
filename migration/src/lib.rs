pub use sea_orm_migration::prelude::*;

mod m20261209_060000_create_job_list_table;
mod m20261210_115206_create_scheduled_jobs;
mod m20261211_055348_create_running_jobs;
mod m20261211_112708_add_repeat_policy;
mod m20261211_145430_add_job_cancellation;
mod m20261212_003649_delayed_run;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261209_060000_create_job_list_table::Migration),
            Box::new(m20261210_115206_create_scheduled_jobs::Migration),
            Box::new(m20261211_055348_create_running_jobs::Migration),
            Box::new(m20261211_112708_add_repeat_policy::Migration),
            Box::new(m20261211_145430_add_job_cancellation::Migration),
            Box::new(m20261212_003649_delayed_run::Migration),
        ]
    }
}
