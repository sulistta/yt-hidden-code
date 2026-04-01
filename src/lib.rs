pub mod adapters;
pub mod app;
pub mod cli;
pub mod config;
pub mod domain;
pub mod error;
pub mod use_cases;

pub type Result<T> = std::result::Result<T, error::AppError>;
