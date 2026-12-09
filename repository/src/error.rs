use derive_more::Display;
use sea_orm::DbErr;

#[derive(Display, Debug)]
#[display("{message}: {kind}")]
pub struct RepositoryError {
    pub kind: RepositoryErrorKind,
    pub message: String,
}

impl std::error::Error for RepositoryError {}

#[derive(thiserror::Error, Display, Debug)]
pub enum RepositoryErrorKind {
    InvalidValue { column: String },
    DbError(#[from] DbErr),
}
