use super::{AuditContext, Connection};
use crate::protocol::Reply;
fn rows(connection: &Connection) -> Vec<Reply> {
    let Reply::Array(rows) = connection.log_reply(&[b"ACL", b"LOG", b"128"]) else {
        panic!("log array")
    };
    rows
}
fn field<'a>(row: &'a Reply, key: &[u8]) -> &'a Reply {
    let Reply::Map(fields) = row else {
        panic!("log map")
    };
    &fields
        .iter()
        .find(|(name, _)| name == &Reply::Bulk(Some(key.to_vec())))
        .unwrap()
        .1
}
fn bulk(bytes: &[u8]) -> Reply {
    Reply::Bulk(Some(bytes.to_vec()))
}
fn reader() -> Connection {
    let mut connection = Connection::testing();
    connection.set_user(
        b"reader",
        &[b"on", b">secret", b"+get", b"+eval", b"~allowed:*"],
    );
    connection.set_client_info(b"id=42 cmd=auth".to_vec());
    assert_eq!(
        connection.authenticate(b"reader", b"secret"),
        Reply::Simple("OK")
    );
    connection
}
#[test]
fn authentication_objects_context_and_password_redaction() {
    let mut connection = reader();
    for _ in 0..2 {
        connection.authenticate_command(
            b"missing\xff",
            b"never-log-this-password",
            b"hElLo",
            AuditContext::Multi,
        );
    }
    let entries = rows(&connection);
    assert_eq!(entries.len(), 1);
    assert_eq!(field(&entries[0], b"reason"), &bulk(b"auth"));
    assert_eq!(field(&entries[0], b"context"), &bulk(b"multi"));
    assert_eq!(field(&entries[0], b"object"), &bulk(b"hElLo"));
    assert_eq!(field(&entries[0], b"username"), &bulk(b"missing\xff"));
    assert_eq!(field(&entries[0], b"count"), &Reply::Integer(2));
    assert_eq!(connection.username(), Some(b"reader".as_slice()));
    let mut wire = vec![];
    connection.log_reply(&[b"ACL", b"LOG"]).encode(&mut wire);
    assert!(!wire
        .windows(b"never-log-this-password".len())
        .any(|part| part == b"never-log-this-password"));
}
#[test]
fn denials_classify_keys_commands_and_execution_context_without_logging_probes() {
    let connection = reader();
    assert!(connection.authorize(&[b"GET", b"allowed:key"]).is_none());
    let policy = connection.policy().unwrap();
    assert!(!policy.allows(&[b"SET", b"allowed:key", b"v"]));
    connection.dryrun(&[b"ACL", b"DRYRUN", b"reader", b"GET", b"denied"]);
    assert!(rows(&connection).is_empty());
    connection.authorize(&[b"SET", b"allowed:key", b"v"]);
    connection.authorize(&[b"GET", b"denied\0\xff"]);
    connection.transaction_error(&[b"GET", b"denied\0\xff"]);
    policy.script_error(&[b"SET", b"allowed:key", b"v"]);
    let entries = rows(&connection);
    assert_eq!(entries.len(), 4);
    for (row, reason, context, object) in [
        (
            &entries[0],
            b"command".as_slice(),
            b"lua".as_slice(),
            b"set".as_slice(),
        ),
        (&entries[1], b"key", b"multi", b"denied\0\xff"),
        (&entries[2], b"key", b"toplevel", b"denied\0\xff"),
        (&entries[3], b"command", b"toplevel", b"set"),
    ] {
        assert_eq!(field(row, b"reason"), &bulk(reason));
        assert_eq!(field(row, b"context"), &bulk(context));
        assert_eq!(field(row, b"object"), &bulk(object));
    }
}
#[test]
fn transaction_rollback_preserves_audit_without_publishing_permissions() {
    let connection = reader();
    let scope = connection.begin_transaction().unwrap();
    scope.connection.set_user(b"reader", &[b"-get"]);
    scope
        .connection
        .transaction_error(&[b"GET", b"allowed:key"]);
    assert!(scope
        .commit(|_, _| Err(Reply::Error("MISCONF rejected")))
        .is_err());
    assert!(connection.authorize(&[b"GET", b"allowed:key"]).is_none());
    let entries = rows(&connection);
    assert_eq!(entries.len(), 1);
    assert_eq!(field(&entries[0], b"context"), &bulk(b"multi"));
    assert_eq!(field(&entries[0], b"object"), &bulk(b"get"));
}
#[test]
fn missing_authentication_is_not_a_permission_denial_log() {
    let admin = Connection::testing();
    admin.set_user(b"default", &[b"off", b"-@all"]);
    let anonymous = Connection::new(admin.store.clone());
    assert!(anonymous.authorize(&[b"GET", b"key"]).is_some());
    assert!(rows(&admin).is_empty());
}

#[test]
fn successful_permission_checks_do_not_format_client_information() {
    let connection = reader();
    assert!(connection
        .authorize_with_info(
            &[b"GET", b"allowed:key"],
            AuditContext::Toplevel,
            || panic!("successful commands must not render audit strings")
        )
        .is_none());
    assert!(connection
        .transaction_error_with_info(&[b"GET", b"allowed:key"], || panic!(
            "successful EXEC checks must not render audit strings"
        ))
        .is_none());
}
