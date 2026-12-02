mod acl;
pub mod acl_store;
mod client_metrics;
pub mod cluster;
mod collections;
pub mod engine;
pub mod function_store;
mod handoff;
#[cfg(feature = "io-diagnostics")]
mod io_diagnostics;
pub mod journal;
pub mod metrics;
mod persistence;
pub mod protocol;
mod random;
pub mod server;
mod server_info;
pub mod value;

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before Unix epoch")
        .as_millis() as i64
}

pub(crate) fn time_reply() -> protocol::Reply {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before Unix epoch");
    protocol::Reply::Array(vec![
        protocol::Reply::Bulk(Some(now.as_secs().to_string().into_bytes())),
        protocol::Reply::Bulk(Some(now.subsec_micros().to_string().into_bytes())),
    ])
}
