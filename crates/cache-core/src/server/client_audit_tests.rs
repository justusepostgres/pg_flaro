//! Native record comparisons; clocks, socket identities and allocation sizes are
//! checked structurally rather than equated across separate server processes.
use crate::protocol::Reply;
use serde_json::Value;
fn bytes(reply: &Reply) -> &[u8] {
    let Reply::Bulk(Some(bytes)) = reply else {
        panic!("expected bulk: {reply:?}")
    };
    bytes
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
pub(super) fn assert_records(records: &[Reply], expected: &Value, command: &[&str]) {
    let expected = expected.as_array().unwrap();
    assert_eq!(
        records.len(),
        expected.len(),
        "record count for {command:?}"
    );
    for (record, expected) in records.iter().zip(expected) {
        let Reply::Map(fields) = record else {
            panic!("expected record")
        };
        let names: Vec<_> = fields
            .iter()
            .map(|(key, _)| std::str::from_utf8(bytes(key)).unwrap())
            .collect();
        let expected_names: Vec<_> = expected["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|key| key.as_str().unwrap())
            .collect();
        assert_eq!(names, expected_names, "record fields for {command:?}");
        let field = |name: &str| -> &Reply {
            &fields
                .iter()
                .find(|(key, _)| bytes(key) == name.as_bytes())
                .unwrap()
                .1
        };
        for name in ["count", "entry-id"] {
            assert_eq!(
                field(name),
                &Reply::Integer(expected[name].as_i64().unwrap()),
                "{name} for {command:?}"
            );
        }
        for (name, value) in expected["bulk"].as_object().unwrap() {
            assert_eq!(
                hex(bytes(field(name))),
                value.as_str().unwrap(),
                "{name} for {command:?}"
            );
        }
        let integer = |name| match field(name) {
            Reply::Integer(value) => *value,
            _ => panic!("integer {name}"),
        };
        let created = integer("timestamp-created");
        let updated = integer("timestamp-last-updated");
        assert!(created > 0 && updated >= created && updated <= crate::now_ms());
        let Reply::Double(age) = field("age-seconds") else {
            panic!("age")
        };
        let age: f64 = age.parse().unwrap();
        assert!(age >= 0.0 && age <= (crate::now_ms() - updated) as f64 / 1000.0 + 0.001);
        let info: std::collections::BTreeMap<_, _> = bytes(field("client-info"))
            .split(|b| *b == b' ')
            .map(|field| {
                let split = field.iter().position(|b| *b == b'=').unwrap();
                (&field[..split], &field[split + 1..])
            })
            .collect();
        for (name, value) in expected["client"].as_object().unwrap() {
            assert_eq!(
                hex(info[name.as_bytes()]),
                value.as_str().unwrap(),
                "client {name} for {command:?}"
            );
        }
        for name in [
            "id",
            "age",
            "idle",
            "qbuf",
            "qbuf-free",
            "rbs",
            "rbp",
            "obl",
            "oll",
            "omem",
            "tot-mem",
            "tot-net-in",
            "tot-net-out",
        ] {
            assert!(
                std::str::from_utf8(info[name.as_bytes()])
                    .unwrap()
                    .parse::<u64>()
                    .is_ok(),
                "numeric {name}"
            );
        }
        for name in ["addr", "laddr"] {
            assert!(
                std::str::from_utf8(info[name.as_bytes()])
                    .unwrap()
                    .parse::<std::net::SocketAddr>()
                    .is_ok(),
                "socket {name}"
            );
        }
        assert!(
            std::str::from_utf8(info[b"fd".as_slice()])
                .unwrap()
                .parse::<i32>()
                .unwrap()
                >= 0
        );
    }
}
