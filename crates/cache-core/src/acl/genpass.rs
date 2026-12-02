//! Password entropy comes exclusively from the operating system CSPRNG.
use crate::protocol::Reply;
pub(crate) fn generate(args: &[&[u8]]) -> Reply {
    generate_with(args, |bytes| getrandom::fill(bytes).map_err(|_| ()))
}
fn generate_with(args: &[&[u8]], fill: impl FnOnce(&mut [u8]) -> Result<(), ()>) -> Reply {
    let bits = match args.len() {
        2 => 256,
        3 => match crate::collections::integer(args[2]) {
            Ok(bits) => bits,
            Err(error) => return error,
        },
        _ => return super::inspection::syntax(args),
    };
    if !(1..=4096).contains(&bits) {
        return Reply::Error("ERR ACL GENPASS argument must be the number of bits for the output password, a positive number up to 4096");
    }
    let chars = (bits as usize).div_ceil(4);
    let mut entropy = vec![0; chars.div_ceil(2)];
    if fill(&mut entropy).is_err() {
        return Reply::Error("ERR operating system random source unavailable");
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut password = Vec::with_capacity(chars);
    for byte in entropy {
        password.push(HEX[(byte >> 4) as usize]);
        if password.len() < chars {
            password.push(HEX[(byte & 15) as usize]);
        }
    }
    Reply::Bulk(Some(password))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bit_lengths_round_up_and_entropy_failures_never_produce_passwords() {
        for bits in 1usize..=4096 {
            let encoded = bits.to_string();
            let reply = generate_with(&[b"ACL", b"GENPASS", encoded.as_bytes()], |bytes| {
                bytes.fill(0xab);
                Ok(())
            });
            let Reply::Bulk(Some(password)) = reply else {
                panic!("valid size rejected");
            };
            assert_eq!(password.len(), bits.div_ceil(4));
            assert!(password
                .iter()
                .enumerate()
                .all(|(i, byte)| *byte == if i % 2 == 0 { b'a' } else { b'b' }));
        }
        assert_eq!(
            generate_with(&[b"ACL", b"GENPASS"], |_| Err(())),
            Reply::Error("ERR operating system random source unavailable")
        );
        for bits in [
            b"0".as_slice(),
            b"-1",
            b"4097",
            b"+1",
            b"01",
            b"1.0",
            b"1\0",
            b"9223372036854775808",
        ] {
            assert!(matches!(
                generate_with(&[b"ACL", b"GENPASS", bits], |_| panic!(
                    "invalid request consumed entropy"
                )),
                Reply::Error(_)
            ));
        }
        let Reply::Bulk(Some(password)) = generate(&[b"ACL", b"GENPASS"]) else {
            panic!("OS entropy unavailable");
        };
        assert_eq!(password.len(), 64);
        assert!(password
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte)));
    }
}
