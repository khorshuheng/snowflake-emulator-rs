//! The engine-level test suite, compiled as a single integration binary.
//!
//! One target rather than one per topic file. Each test binary embeds the
//! library plus DataFusion's debug info (~1.1 GB), so a separate binary per
//! topic paid a separate rebuild and link on every `src/` change: measured at
//! 38-46 s across fifteen targets against 10-12 s for this one. The topic
//! modules below are unchanged - only the crate boundary moved, which is why
//! each of them now reaches the shared harness through `crate::common` instead
//! of declaring `mod common;` itself.
//!
//! The tests drive `Engine` directly: no HTTP layer, so a case costs about a
//! millisecond. Wire behaviour (types, error mapping, sessions, file transfer)
//! lives in `tests/connector/` instead.


mod common;

mod aggregates;
mod array_functions;
mod ddl;
mod dml;
mod functions;
mod http_session;
mod logical_types;
mod merge;
mod query;
mod scenarios;
mod session;
mod session_variables;
mod stage;
mod transactions;
mod udf;
