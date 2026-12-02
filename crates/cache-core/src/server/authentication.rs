//! Authentication for the currently supported unrestricted default/nopass user.
//! These responses do not configure a password or provide access control.
use crate::protocol::Reply;

pub(super) fn default_user(username: &[u8]) -> Result<(), Reply> {
    if username == b"default" {
        Ok(())
    } else {
        Err(Reply::Error(
            "WRONGPASS invalid username-password pair or user is disabled.",
        ))
    }
}

pub(super) fn auth(args: &[&[u8]], cluster: bool) -> Reply {
    match args {
        [_] | [] => Reply::Error("ERR wrong number of arguments for 'auth' command"),
        [_, _] => Reply::Error("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?"),
        [_, username, _] => {
            if username.split(|byte| *byte == 0).next() == Some(b"internal connection".as_slice()) {
                // There is no Redis cluster-bus secret in this implementation.
                // Never grant internal privileges through the default nopass user.
                return if cluster {
                    Reply::Error("WRONGPASS invalid internal password")
                } else {
                    Reply::Error("ERR Cannot authenticate as an internal connection on non-cluster instances")
                };
            }
            default_user(username).map_or_else(|error| error, |_| Reply::Simple("OK"))
        }
        _ => Reply::Error("ERR syntax error"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nopass_auth_never_accepts_unknown_or_internal_users() {
        for password in [b"".as_slice(), b"password", b"\0\xff"] {
            assert_eq!(
                auth(&[b"AUTH", b"default", password], false),
                Reply::Simple("OK")
            );
            assert!(
                matches!(auth(&[b"AUTH", password], false), Reply::Error(message) if message.starts_with("ERR AUTH <password>"))
            );
            for user in [b"Default".as_slice(), b"default\0", b"", b"\xff"] {
                assert_eq!(
                    auth(&[b"AUTH", user, password], false),
                    default_user(user).unwrap_err()
                );
            }
            for cluster in [false, true] {
                for user in [
                    b"internal connection".as_slice(),
                    b"internal connection\0suffix",
                ] {
                    assert!(matches!(
                        auth(&[b"AUTH", user, password], cluster),
                        Reply::Error(_)
                    ));
                }
            }
        }
    }
}
