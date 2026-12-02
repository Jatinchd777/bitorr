use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BValue {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<BValue>),
    Dict(BTreeMap<Vec<u8>, BValue>),
}

#[derive(Debug)]
pub struct ParsedSpan {
    pub value: BValue,
    pub start: usize,
    pub end: usize,
}

pub fn parse_bencode(input: &[u8]) -> Result<ParsedSpan, String> {
    let mut pos = 0;
    parse_at(input, &mut pos)
}

pub fn find_dict_value_span(input: &[u8], target_key: &[u8]) -> Result<(usize, usize), String> {
    let mut pos = 0;
    if input.get(pos) != Some(&b'd') {
        return Err("expected top-level dictionary".into());
    }
    pos += 1;

    while pos < input.len() && input[pos] != b'e' {
        let key_span = parse_at(input, &mut pos)?;
        let val_span = parse_at(input, &mut pos)?;
        if let BValue::Bytes(k) = key_span.value {
            if k == target_key {
                return Ok((val_span.start, val_span.end));
            }
        } else {
            return Err("dictionary key must be a byte string".into());
        }
    }

    Err(format!(
        "key {:?} not found in dictionary",
        String::from_utf8_lossy(target_key)
    ))
}

fn parse_at(input: &[u8], pos: &mut usize) -> Result<ParsedSpan, String> {
    let start = *pos;
    let &b = input.get(*pos).ok_or("unexpected EOF")?;

    let value = match b {
        b'i' => {
            *pos += 1;
            let end_idx = input[*pos..]
                .iter()
                .position(|&c| c == b'e')
                .ok_or("unterminated integer")?;
            let num_slice = &input[*pos..*pos + end_idx];
            if num_slice.is_empty() {
                return Err("empty integer".into());
            }
            // Reject leading zeros except "-0" check / "0"
            if num_slice == b"-0" {
                return Err("invalid -0".into());
            }
            if num_slice.len() > 1 {
                let first = if num_slice[0] == b'-' {
                    num_slice[1]
                } else {
                    num_slice[0]
                };
                if first == b'0' {
                    return Err("leading zero in integer".into());
                }
            }
            let s = std::str::from_utf8(num_slice).map_err(|_| "invalid utf8 in int")?;
            let n: i64 = s.parse().map_err(|e| format!("bad int: {e}"))?;
            *pos += end_idx + 1; // skip 'e'
            BValue::Int(n)
        }
        b'l' => {
            *pos += 1;
            let mut items = Vec::new();
            while *pos < input.len() && input[*pos] != b'e' {
                items.push(parse_at(input, pos)?.value);
            }
            if *pos >= input.len() {
                return Err("unterminated list".into());
            }
            *pos += 1; // skip 'e'
            BValue::List(items)
        }
        b'd' => {
            *pos += 1;
            let mut map = BTreeMap::new();
            while *pos < input.len() && input[*pos] != b'e' {
                let key_span = parse_at(input, pos)?;
                let key = match key_span.value {
                    BValue::Bytes(k) => k,
                    _ => return Err("dict key must be byte string".into()),
                };
                let val = parse_at(input, pos)?.value;
                map.insert(key, val);
            }
            if *pos >= input.len() {
                return Err("unterminated dict".into());
            }
            *pos += 1; // skip 'e'
            BValue::Dict(map)
        }
        b'0'..=b'9' => {
            let colon_idx = input[*pos..]
                .iter()
                .position(|&c| c == b':')
                .ok_or("missing ':' in byte string")?;
            let len_str = std::str::from_utf8(&input[*pos..*pos + colon_idx])
                .map_err(|_| "invalid string length utf8")?;
            let len: usize = len_str
                .parse()
                .map_err(|e| format!("bad string len: {e}"))?;
            let data_start = *pos + colon_idx + 1;
            let data_end = data_start
                .checked_add(len)
                .ok_or("string length overflow")?;
            if data_end > input.len() {
                return Err("byte string exceeds input".into());
            }
            let bytes = input[data_start..data_end].to_vec();
            *pos = data_end;
            BValue::Bytes(bytes)
        }
        _ => return Err(format!("unexpected byte {b:#x} at {}", *pos)),
    };

    Ok(ParsedSpan {
        value,
        start,
        end: *pos,
    })
}
