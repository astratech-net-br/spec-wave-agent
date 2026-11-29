//! Biblioteca do spec-wave-agent — exposta para os testes de integração;
//! o binário (main.rs) é só orquestração sobre estes módulos.

pub mod api;
pub mod ci;
pub mod config;
pub mod lease;
pub mod live;
pub mod progress;
pub mod queue;
pub mod runner;
pub mod shell;
pub mod usage;
