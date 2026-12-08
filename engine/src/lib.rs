//! Wedge financial analytics workload running on Tundra and served via IglooDB.
pub mod circuit;
pub mod finance;
pub mod optimistic;
pub mod schema;

pub use circuit::{FinanceCircuit, FinanceWorkloadConfig};
pub use schema::{input_schemas, view_schemas, Relation};
