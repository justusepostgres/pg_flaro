//! Redis FUNCTION DUMP's RDB function records, version footer and CRC64.
//! Lua validation and catalog publication happen after binary decoding.
use crate::{engine::rdb, protocol::Reply};
const CHECKSUM: Reply = Reply::Error("ERR DUMP payload version or checksum are wrong");

pub(super) fn encode<'a>(sources: impl IntoIterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut out = Vec::new();
    for source in sources {
        out.push(245);
        rdb::string(&mut out, source);
    }
    out.extend_from_slice(&12u16.to_le_bytes());
    let checksum = rdb::checksum(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    out
}

pub(super) struct Decoder<'a> {
    reader: rdb::read::Reader<'a>,
}
impl<'a> Decoder<'a> {
    pub fn new(payload: &'a [u8]) -> Result<Self, Reply> {
        if payload.len() < 10 {
            return Err(CHECKSUM);
        }
        let end = payload.len() - 10;
        if u16::from_le_bytes(payload[end..end + 2].try_into().unwrap()) > 12
            || rdb::checksum(&payload[..end + 2])
                != u64::from_le_bytes(payload[end + 2..].try_into().unwrap())
        {
            return Err(CHECKSUM);
        }
        Ok(Self {
            reader: rdb::read::Reader::new(&payload[..end]),
        })
    }
    pub fn next_source(&mut self) -> Result<Option<Vec<u8>>, Reply> {
        if self.reader.pos == self.reader.bytes.len() {
            return Ok(None);
        }
        match self.reader.byte()? {
            245 => {}
            246 => return Err(Reply::Error("ERR Pre-GA function format not supported")),
            _ => return Err(Reply::Error("ERR given type is not a function")),
        }
        self.reader
            .string()
            .map(Some)
            .map_err(|_| Reply::Error("ERR Failed loading library payload"))
    }
}
pub(super) fn decode(payload: &[u8]) -> Result<Vec<Vec<u8>>, Reply> {
    let mut decoder = Decoder::new(payload)?;
    let mut sources = Vec::new();
    while let Some(source) = decoder.next_source()? {
        sources.push(source);
    }
    Ok(sources)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }
    #[test]
    fn native_dumps_and_independently_restored_exports_interoperate() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../function-dump-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        assert_eq!(fixtures["libraries"].as_array().unwrap().len(), 6);
        assert_eq!(fixtures["invalid"].as_array().unwrap().len(), 11);
        assert!(
            fixtures["libraries"]
                .as_array()
                .unwrap()
                .iter()
                .any(|case| bytes(case["native"].as_str().unwrap()).get(1) == Some(&0xc3)),
            "native LZF coverage"
        );
        for case in fixtures["libraries"].as_array().unwrap() {
            let expected: Vec<Vec<u8>> = case["sources"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| bytes(s.as_str().unwrap()))
                .collect();
            let mut decoded = decode(&bytes(case["native"].as_str().unwrap())).unwrap();
            decoded.sort();
            let mut sorted = expected.clone();
            sorted.sort();
            assert_eq!(decoded, sorted);
            let encoded = encode(expected.iter().map(Vec::as_slice));
            assert_eq!(encoded, bytes(case["export"].as_str().unwrap()));
            assert_eq!(case["restore"], "2b4f4b0d0a");
            assert_eq!(decode(&encoded).unwrap(), expected);
            // Truncated headers, bodies and footer cannot pass checksum validation.
            for end in (0..encoded.len().min(128)).chain([encoded.len() / 2, encoded.len() - 1]) {
                assert!(decode(&encoded[..end]).is_err());
            }
        }
        for case in fixtures["invalid"].as_array().unwrap() {
            let reply = decode(&bytes(case["payload"].as_str().unwrap())).unwrap_err();
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            assert_eq!(wire, bytes(case["wire"].as_str().unwrap()));
        }
    }
}
