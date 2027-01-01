//! The embedding API and the client: connecting, waits, deadlines, handover, worker registration and status.
//!
//! Run one module with `cargo test -p trellis --test client_app <module>::`.

// Test code begins its own transactions: the write fence (`trellis::fence`)
// is for the engine's, and `clippy.toml` disallows the rest there.
#![allow(clippy::disallowed_methods)]

#[path = "../support/mod.rs"]
#[allow(dead_code, unused_imports)]
mod support;

mod app;
mod app_await_busy_stream;
mod app_await_quiet_stream;
mod app_converge;
mod blocking_trellis;
mod build_turns;
mod call_deadline;
mod call_fence;
mod chained_define_before_build;
mod claims;
mod client_e2e;
mod connectivity;
mod converge;
mod cross_instance_target_source;
mod dml_only_worker;
mod identity;
mod instance_metrics;
mod leave;
mod live_covers_dml;
mod live_means_steady_state;
mod liveness;
mod logical_restore;
mod owner_fence;
mod paused_transform_message;
mod schema_dump_restore;
mod tcp_keepalives;
mod tls_connect;
mod transform_status_lifecycle;
mod upstream_build_releases;
mod version_handover;
mod wake_channel;
mod worker_registry;
mod write_fence;
