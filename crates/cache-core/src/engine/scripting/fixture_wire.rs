//! Test-only RESP normalization. Only map-pair and set-member order is ignored;
//! arrays, types, payloads, pair association and duplicate counts are retained.
pub(super) fn canonical_hex(hex: &str) -> String {
    assert!(hex.len().is_multiple_of(2));
    let bytes: Vec<u8> = hex
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let mut rest = bytes.as_slice();
    let canonical = frame(&mut rest);
    assert!(rest.is_empty());
    canonical.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn frame(rest: &mut &[u8]) -> Vec<u8> {
    let end = rest.windows(2).position(|pair| pair == b"\r\n").unwrap() + 2;
    let header = &rest[..end];
    let mut output = header.to_vec();
    let tag = header[0];
    *rest = &rest[end..];
    if matches!(tag, b'$' | b'=' | b'!') {
        let length = std::str::from_utf8(&header[1..end - 2])
            .unwrap()
            .parse::<i64>()
            .unwrap();
        if length >= 0 {
            let length = length as usize;
            assert_eq!(&rest[length..length + 2], b"\r\n");
            output.extend_from_slice(&rest[..length + 2]);
            *rest = &rest[length + 2..];
        } else {
            assert_eq!(length, -1);
        }
    } else if matches!(tag, b'*' | b'~' | b'%' | b'>') {
        let count = std::str::from_utf8(&header[1..end - 2])
            .unwrap()
            .parse::<i64>()
            .unwrap();
        assert!(count >= -1);
        let mut members = Vec::new();
        for _ in 0..count {
            let mut member = frame(rest);
            if tag == b'%' {
                member.extend(frame(rest));
            }
            members.push(member);
        }
        if matches!(tag, b'~' | b'%') {
            members.sort();
        }
        for member in members {
            output.extend(member);
        }
    } else {
        assert!(matches!(
            tag,
            b'+' | b'-' | b':' | b'_' | b'#' | b',' | b'('
        ));
    }
    output
}
#[test]
fn normalization_ignores_only_unordered_container_order() {
    let canonical = |bytes: &[u8]| {
        let mut rest = bytes;
        let value = frame(&mut rest);
        assert!(rest.is_empty());
        value
    };
    assert_eq!(
        canonical(b"~2\r\n+a\r\n+b\r\n"),
        canonical(b"~2\r\n+b\r\n+a\r\n")
    );
    assert_eq!(
        canonical(b"%2\r\n+a\r\n:1\r\n+b\r\n:2\r\n"),
        canonical(b"%2\r\n+b\r\n:2\r\n+a\r\n:1\r\n")
    );
    assert_ne!(
        canonical(b"*2\r\n+a\r\n+b\r\n"),
        canonical(b"*2\r\n+b\r\n+a\r\n")
    );
    assert_ne!(canonical(b"+a\r\n"), canonical(b"$1\r\na\r\n"));
    assert_ne!(
        canonical(b"%2\r\n+a\r\n:1\r\n+b\r\n:2\r\n"),
        canonical(b"%2\r\n+a\r\n:2\r\n+b\r\n:1\r\n")
    );
    assert_ne!(canonical(b"~2\r\n+a\r\n+a\r\n"), canonical(b"~1\r\n+a\r\n"));
}
