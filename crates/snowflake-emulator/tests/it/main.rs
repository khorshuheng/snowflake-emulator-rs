//! The engine-level test suite, compiled as a single integration binary.
//!
//! One target rather than one per topic file. Each test binary embeds the
//! library and DataFusion's debug info, so a separate binary per topic pays a
//! separate rebuild and relink on every `src/` change; the measurements that
//! chose this shape are in the commit that merged the topic files. The modules
//! below reach the shared harness as `crate::common` rather than declaring
//! `mod common;` themselves.
//!
//! The tests drive `Engine` directly: no HTTP layer, so a case costs about a
//! millisecond. Wire behaviour (types, error mapping, sessions, file transfer)
//! lives in `tests/connector/` instead.

mod common;

mod aggregates;
mod array_functions;
mod bindings;
mod casing;
mod conditional_types;
mod ddl;
mod dml;
mod functions;
mod http_session;
mod literals;
mod logical_types;
mod merge;
mod query;
mod scenarios;
mod session;
mod session_variables;
mod stage;
mod storage;
mod transactions;
mod udf;
mod procedure;
