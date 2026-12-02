//! Durable ACL policy, authenticated connection identities and transaction staging.
#[allow(dead_code)]
mod keys;

#[allow(dead_code)]
mod commands;

#[allow(dead_code)]
mod selector;

#[allow(dead_code)]
mod user;

#[allow(dead_code)]
mod registry;

#[allow(dead_code)]
mod snapshot;

#[allow(dead_code)]
pub(crate) mod persistence;

#[allow(dead_code)]
mod policy;
pub(crate) use policy::Policy;

#[allow(dead_code)]
mod connection;
pub(crate) use connection::{Connection, Shared};

mod inspection;
pub(crate) use inspection::categories;

mod genpass;
pub(crate) use genpass::generate as generate_password;

mod dryrun;

#[allow(dead_code)]
mod mutation_reply;

#[allow(dead_code)]
mod transaction;

mod administration;
pub(crate) use administration::{help as help_reply, NO_ACL_FILE};

#[allow(dead_code)]
mod log;

pub(crate) use log::Context as AuditContext;

#[cfg(test)]
mod audit_tests;
