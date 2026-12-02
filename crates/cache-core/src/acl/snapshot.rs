//! Internal recovery format, not a Redis ACL file. Never stores plaintext passwords
//! or live principal identities. Catalog versions must be migrated explicitly.
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Catalog {
    pub version: u32,
    pub command_catalog: String,
    pub users: Vec<Record>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub name: Vec<u8>,
    pub user: User,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct User {
    pub enabled: bool,
    pub nopass: bool,
    pub sanitize_payload: bool,
    pub password_hashes: Vec<String>,
    pub root: Selector,
    pub selectors: Vec<Selector>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selector {
    pub all_channels: bool,
    pub commands: Commands,
    pub key_rules: Vec<Vec<u8>>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Commands {
    pub future: bool,
    pub rules: Vec<Vec<u8>>,
    pub allowed: Vec<String>,
    pub first_args: Vec<(String, Vec<Vec<u8>>)>,
}
