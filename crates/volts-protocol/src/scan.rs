//! Size-aware pre-parse scan: naive bracket depth and a literal `"PUBLISH"` hint.

/// Minimum frame length before the 8-byte fast skip path is considered.
pub const CHUNK_SCAN_MIN_LEN: usize = 1024;

/// Prefix bytes inspected for bracket-heavy frames (nested documents).
const BRACKET_DENSE_PREFIX: usize = 256;
/// Structural-byte share in the prefix that keeps the scalar path.
const BRACKET_DENSE_SHARE: usize = 4;
const PUBLISH_LITERAL: &[u8; 9] = b"\"PUBLISH\"";
const CHUNK: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngressScan {
    pub max_depth: usize,
    pub publish_literal: bool,
}

/// Scan used on the broker hot path; dispatches by frame size and bracket density.
#[inline]
pub fn ingress_scan(text: &str) -> IngressScan {
    if text.len() < CHUNK_SCAN_MIN_LEN || frame_looks_bracket_dense(text) {
        ingress_scan_scalar(text)
    } else {
        ingress_scan_chunked(text)
    }
}

fn frame_looks_bracket_dense(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() < CHUNK_SCAN_MIN_LEN {
        return false;
    }
    let sample = bytes.len().min(BRACKET_DENSE_PREFIX);
    let structural = bytes[..sample]
        .iter()
        .filter(|&&b| matches!(b, b'{' | b'}' | b'[' | b']'))
        .count();
    structural.saturating_mul(BRACKET_DENSE_SHARE) >= sample
}

/// Reference byte-at-a-time scan (small frames and differential tests).
pub fn ingress_scan_scalar(text: &str) -> IngressScan {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut max = 0usize;
    let mut publish_state = 0usize;
    let mut publish_literal = false;
    for &b in bytes {
        match b {
            b'{' | b'[' => {
                depth += 1;
                max = max.max(depth);
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
        if !publish_literal {
            publish_literal = feed_publish(&mut publish_state, b);
        }
    }
    IngressScan {
        max_depth: max,
        publish_literal,
    }
}

fn ingress_scan_chunked(text: &str) -> IngressScan {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut max = 0usize;
    let mut publish_state = 0usize;
    let mut publish_literal = false;
    let mut i = 0usize;

    while i < bytes.len() {
        let tail = bytes.len() - i;
        if tail >= CHUNK {
            let chunk = u64::from_le_bytes(bytes[i..i + CHUNK].try_into().unwrap());
            let need_publish = !publish_literal;
            if !chunk_needs_scalar(chunk, need_publish) {
                i += CHUNK;
                continue;
            }
        }

        let b = bytes[i];
        match b {
            b'{' | b'[' => {
                depth += 1;
                max = max.max(depth);
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
        if !publish_literal {
            publish_literal = feed_publish(&mut publish_state, b);
        }
        i += 1;
    }

    IngressScan {
        max_depth: max,
        publish_literal,
    }
}

#[inline]
fn feed_publish(state: &mut usize, b: u8) -> bool {
    if b == PUBLISH_LITERAL[*state] {
        *state += 1;
        if *state == PUBLISH_LITERAL.len() {
            *state = 0;
            return true;
        }
    } else {
        *state = usize::from(b == PUBLISH_LITERAL[0]);
    }
    false
}

#[inline]
fn chunk_needs_scalar(chunk: u64, need_publish: bool) -> bool {
    if has_structural(chunk) {
        return true;
    }
    need_publish && has_publish_byte(chunk)
}

#[inline]
fn has_structural(chunk: u64) -> bool {
    matches_byte(chunk, b'{')
        || matches_byte(chunk, b'}')
        || matches_byte(chunk, b'[')
        || matches_byte(chunk, b']')
}

#[inline]
fn has_publish_byte(chunk: u64) -> bool {
    PUBLISH_LITERAL.iter().any(|&c| matches_byte(chunk, c))
}

/// SWAR test for one byte equality in a little-endian u64 chunk.
#[inline]
fn matches_byte(chunk: u64, byte: u8) -> bool {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    let x = chunk ^ (u64::from(byte) * LO);
    (x.wrapping_sub(LO) & !x & HI) != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn publish_frame(payload: &str) -> String {
        format!(
            r#"{{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{}}}"#,
            serde_json::to_string(payload).unwrap()
        )
    }

    #[test]
    fn dispatch_picks_scalar_for_bracket_dense_frames() {
        let nested = {
            let mut s =
                String::from(r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"l":[""#);
            for _ in 0..256 {
                s.push_str(r#"{"c":["#);
            }
            s.push_str("null");
            for _ in 0..256 {
                s.push_str("]}");
            }
            s.push_str("]}}");
            s
        };
        assert!(frame_looks_bracket_dense(&nested));
        let bulk = publish_frame(&"a".repeat(8_192));
        assert!(!frame_looks_bracket_dense(&bulk));
    }

    #[test]
    fn publish_literal_matches_substring() {
        let samples = [
            r#"{"op":"PUBLISH","rid":"r"}"#,
            r#"{"op":"NOPE","data":"\"PUBLISH\""}"#,
            r#"{"op":"PUBLISH","x":"PUBLISH"}"#,
            r#"{}"#,
        ];
        for text in samples {
            let scalar = ingress_scan_scalar(text);
            assert_eq!(
                scalar.publish_literal,
                text.contains("\"PUBLISH\""),
                "{text}"
            );
        }
    }

    #[test]
    fn scalar_and_chunked_agree_on_corpus() {
        let mut corpus: Vec<String> = vec![
            r#"{"op":"PING","rid":"x"}"#.into(),
            publish_frame("small"),
            publish_frame(&"a".repeat(8_192)),
            publish_frame(&"x\"y{}[]PUBLISH".repeat(64)),
            format!("{}{}", "[".repeat(50), "]".repeat(50)),
            r#"{"op":"PUBLISH","rid":"r","nest":"\"{}[]"}"#.into(),
        ];
        for pad in [0usize, 1, 7, 8, 9, 1023, 1024, 1025, 4096, 65536] {
            corpus.push(publish_frame(&"z".repeat(pad)));
            corpus.push(format!(
                r#"{{"op":"PUBLISH","rid":"r","bulk":"{}"}}"#,
                "q".repeat(pad)
            ));
        }
        for text in &corpus {
            let a = ingress_scan_scalar(text);
            let b = ingress_scan_chunked(text);
            assert_eq!(a, b, "chunked mismatch for len {}", text.len());
            assert_eq!(
                ingress_scan(text),
                if text.len() < CHUNK_SCAN_MIN_LEN || frame_looks_bracket_dense(text) {
                    a
                } else {
                    b
                }
            );
        }
    }

    #[test]
    fn depth_matches_naive_bracket_count() {
        fn naive(text: &str) -> usize {
            let mut depth = 0usize;
            let mut max = 0usize;
            for b in text.bytes() {
                match b {
                    b'{' | b'[' => {
                        depth += 1;
                        max = max.max(depth);
                    }
                    b'}' | b']' => depth = depth.saturating_sub(1),
                    _ => {}
                }
            }
            max
        }
        let heavy = publish_frame(&"[]{}".repeat(100));
        let brackets = format!("{}{}", "[".repeat(40), "]".repeat(40));
        for text in [r#"{"a":["}",{"]}]}"#, heavy.as_str(), brackets.as_str()] {
            assert_eq!(ingress_scan(text).max_depth, naive(text));
        }
    }

    #[test]
    fn fuzzish_random_bytes_no_panic() {
        let mut x = 0x9e37_79b9_u64;
        for _ in 0..2000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let len = (x as usize % 12_000) + 1;
            let mut bytes = Vec::with_capacity(len);
            for _ in 0..len {
                x ^= x << 5;
                bytes.push((x >> 32) as u8);
            }
            if let Ok(text) = std::str::from_utf8(&bytes) {
                assert_eq!(ingress_scan_scalar(text), ingress_scan_chunked(text));
            }
        }
    }
}
