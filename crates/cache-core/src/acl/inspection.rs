//! ACL introspection lists executable commands, not the broader policy catalog.
use crate::protocol::Reply;
pub(crate) fn categories(args: &[&[u8]]) -> Reply {
    let categories = super::commands::categories();
    if args.len() == 2 {
        return Reply::Array(
            categories
                .iter()
                .map(|name| Reply::Bulk(Some(name.as_bytes().to_vec())))
                .collect(),
        );
    }
    if args.len() != 3 {
        return syntax(args);
    }
    let name = args[2].split(|byte| *byte == 0).next().unwrap();
    if !categories
        .iter()
        .any(|category| name.eq_ignore_ascii_case(category.as_bytes()))
    {
        let mut error = [
            b"ERR Unknown category '".as_slice(),
            &name[..name.len().min(128)],
            b"'",
        ]
        .concat();
        for byte in &mut error {
            if matches!(byte, b'\r' | b'\n') {
                *byte = b' ';
            }
        }
        return Reply::BinaryError(error);
    }
    crate::cluster::command(&[b"COMMAND", b"LIST", b"FILTERBY", b"ACLCAT", name])
}

pub(super) fn syntax(args: &[&[u8]]) -> Reply {
    let sub = args[1].split(|byte| *byte == 0).next().unwrap();
    let mut error = [
        b"ERR unknown subcommand or wrong number of arguments for '".as_slice(),
        &sub[..sub.len().min(128)],
        b"'. Try ACL HELP.",
    ]
    .concat();
    for byte in &mut error {
        if matches!(byte, b'\r' | b'\n') {
            *byte = b' ';
        }
    }
    Reply::BinaryError(error)
}
