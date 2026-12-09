use actix_web::{App, HttpServer, web};
use sea_orm::Database;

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

    HttpServer::new(move || App::new().app_data(database.clone()).service(api::scope()))
        .bind(("127.0.0.1", 8080))?
        .run()
        .await
}
