//! `LIKE` patterns: reference broker regular expressions, or anchored SQL wildcards (`%`, `_`).

use std::sync::Arc;

pub const MAX_LIKE_PATTERN_BYTES: usize = 512;

const REGEX_META: &[char] = &[
    '^', '$', '.', '*', '+', '?', '(', ')', '[', ']', '{', '}', '|', '\\',
];

/// Compiled `LIKE` pattern with source-text equality.
#[derive(Debug, Clone)]
pub struct LikePattern {
    source: String,
    matcher: Matcher,
}

#[derive(Debug, Clone)]
enum Matcher {
    Regex(Arc<regex::Regex>),
    Sql(SqlPattern),
}

impl LikePattern {
    /// reference broker semantics (unanchored regex) unless the pattern contains `%` and no regex
    /// metacharacters, in which case it is an anchored SQL wildcard pattern.
    pub fn new(source: &str) -> Option<Self> {
        if source.contains('%') && !source.contains(REGEX_META) {
            Self::sql(source)
        } else {
            Self::regex(source)
        }
    }

    pub fn regex(source: &str) -> Option<Self> {
        if source.len() > MAX_LIKE_PATTERN_BYTES {
            return None;
        }
        let regex = regex::RegexBuilder::new(source)
            .size_limit(1 << 20)
            .dfa_size_limit(1 << 20)
            .build()
            .ok()?;
        Some(Self {
            source: source.to_string(),
            matcher: Matcher::Regex(Arc::new(regex)),
        })
    }

    /// Anchored SQL pattern: `%` matches any run of characters, `_` exactly one.
    pub fn sql(source: &str) -> Option<Self> {
        if source.len() > MAX_LIKE_PATTERN_BYTES {
            return None;
        }
        Some(Self {
            source: source.to_string(),
            matcher: Matcher::Sql(SqlPattern::compile(source)),
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn is_sql(&self) -> bool {
        matches!(self.matcher, Matcher::Sql(_))
    }

    /// Name of the SQL matcher strategy (`exact`, `prefix`, `suffix`, `contains`, `glob`),
    /// or `regex`.
    pub fn strategy(&self) -> &'static str {
        match &self.matcher {
            Matcher::Regex(_) => "regex",
            Matcher::Sql(SqlPattern::Exact(_)) => "exact",
            Matcher::Sql(SqlPattern::Prefix(_)) => "prefix",
            Matcher::Sql(SqlPattern::Suffix(_)) => "suffix",
            Matcher::Sql(SqlPattern::Contains(_)) => "contains",
            Matcher::Sql(SqlPattern::Glob(_)) => "glob",
        }
    }

    pub fn is_match(&self, s: &str) -> bool {
        match &self.matcher {
            Matcher::Regex(r) => r.is_match(s),
            Matcher::Sql(p) => p.is_match(s),
        }
    }
}

impl PartialEq for LikePattern {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source && self.is_sql() == other.is_sql()
    }
}

#[derive(Debug, Clone)]
enum SqlPattern {
    Exact(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
    Glob(Glob),
}

/// `%`-separated segments; each segment has a fixed character length.
#[derive(Debug, Clone)]
struct Glob {
    segments: Vec<Segment>,
    anchored_start: bool,
    anchored_end: bool,
}

#[derive(Debug, Clone)]
struct Segment {
    pieces: Vec<Piece>,
}

#[derive(Debug, Clone)]
enum Piece {
    Lit(String),
    AnyChars(usize),
}

impl SqlPattern {
    fn compile(src: &str) -> Self {
        let anchored_start = !src.starts_with('%');
        let anchored_end = !src.ends_with('%');
        let parts: Vec<&str> = src.split('%').filter(|p| !p.is_empty()).collect();
        if !src.contains('_') {
            match (parts.as_slice(), anchored_start, anchored_end) {
                ([], _, _) if !src.is_empty() => return Self::Prefix(String::new()),
                ([], _, _) => return Self::Exact(String::new()),
                ([one], true, true) => return Self::Exact(one.to_string()),
                ([one], true, false) => return Self::Prefix(one.to_string()),
                ([one], false, true) => return Self::Suffix(one.to_string()),
                ([one], false, false) => return Self::Contains(one.to_string()),
                _ => {}
            }
        }
        let segments = parts.iter().map(|p| Segment::compile(p)).collect();
        Self::Glob(Glob {
            segments,
            anchored_start,
            anchored_end,
        })
    }

    fn is_match(&self, s: &str) -> bool {
        match self {
            Self::Exact(p) => s == p,
            Self::Prefix(p) => s.starts_with(p.as_str()),
            Self::Suffix(p) => s.ends_with(p.as_str()),
            Self::Contains(p) => s.contains(p.as_str()),
            Self::Glob(g) => g.is_match(s),
        }
    }
}

impl Segment {
    fn compile(src: &str) -> Self {
        let mut pieces = Vec::new();
        let mut lit = String::new();
        let mut any = 0usize;
        for c in src.chars() {
            if c == '_' {
                if !lit.is_empty() {
                    pieces.push(Piece::Lit(std::mem::take(&mut lit)));
                }
                any += 1;
            } else {
                if any > 0 {
                    pieces.push(Piece::AnyChars(any));
                    any = 0;
                }
                lit.push(c);
            }
        }
        if !lit.is_empty() {
            pieces.push(Piece::Lit(lit));
        }
        if any > 0 {
            pieces.push(Piece::AnyChars(any));
        }
        Self { pieces }
    }

    fn char_len(&self) -> usize {
        self.pieces
            .iter()
            .map(|p| match p {
                Piece::Lit(l) => l.chars().count(),
                Piece::AnyChars(n) => *n,
            })
            .sum()
    }

    /// Byte end of a match starting at byte `at`, if the segment matches there.
    fn match_at(&self, s: &str, mut at: usize) -> Option<usize> {
        for piece in &self.pieces {
            match piece {
                Piece::Lit(l) => {
                    if !s[at..].starts_with(l.as_str()) {
                        return None;
                    }
                    at += l.len();
                }
                Piece::AnyChars(n) => at = advance_chars(s, at, *n)?,
            }
        }
        Some(at)
    }

    /// Leftmost match at or after byte `from`; returns the byte end.
    fn find_from(&self, s: &str, from: usize) -> Option<usize> {
        let lead = match self.pieces.first() {
            Some(Piece::Lit(l)) => Some(l.as_str()),
            _ => None,
        };
        let mut start = from;
        loop {
            if let Some(lead) = lead {
                start += s[start..].find(lead)?;
            }
            if let Some(end) = self.match_at(s, start) {
                return Some(end);
            }
            start = advance_chars(s, start, 1)?;
        }
    }
}

impl Glob {
    // Each segment has a fixed width, so taking the leftmost match of every middle segment
    // is optimal: no backtracking across `%` boundaries is ever needed.
    fn is_match(&self, s: &str) -> bool {
        let mut segs: &[Segment] = &self.segments;
        let mut pos = 0usize;
        if self.anchored_start {
            let Some((first, rest)) = segs.split_first() else {
                return s.is_empty();
            };
            let Some(end) = first.match_at(s, 0) else {
                return false;
            };
            if rest.is_empty() && self.anchored_end {
                return end == s.len();
            }
            pos = end;
            segs = rest;
        }
        let mut tail_start = s.len();
        if self.anchored_end {
            let Some((last, rest)) = segs.split_last() else {
                return true;
            };
            let Some(start) = retreat_chars(s, s.len(), last.char_len()) else {
                return false;
            };
            if start < pos || last.match_at(s, start) != Some(s.len()) {
                return false;
            }
            tail_start = start;
            segs = rest;
        }
        for seg in segs {
            match seg.find_from(&s[..tail_start], pos) {
                Some(end) => pos = end,
                None => return false,
            }
        }
        true
    }
}

fn advance_chars(s: &str, at: usize, n: usize) -> Option<usize> {
    let mut it = s[at..].char_indices();
    for _ in 0..n {
        it.next()?;
    }
    Some(at + it.next().map_or(s.len() - at, |(i, _)| i))
}

fn retreat_chars(s: &str, at: usize, n: usize) -> Option<usize> {
    let mut it = s[..at].char_indices().rev();
    let mut start = at;
    for _ in 0..n {
        start = it.next()?.0;
    }
    Some(start)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(p: &str, s: &str) -> bool {
        LikePattern::new(p).unwrap().is_match(s)
    }

    #[test]
    fn regex_semantics_kept_for_reference_patterns() {
        let p = LikePattern::new("^AA").unwrap();
        assert!(!p.is_sql());
        assert!(m("^AA", "AAPL"));
        assert!(!m("^AA", "BAAP"));
        assert!(m("AA", "BAAP"), "regex is unanchored");
        assert!(m("ORD_1", "xORD_1y"), "no % means regex");
        assert!(
            m("^A.%$", "AB%"),
            "metachar wins: % is a literal in regex mode"
        );
        assert!(LikePattern::new("(").is_none());
    }

    #[test]
    fn sql_fast_paths() {
        let cases = [
            ("AA%", "prefix"),
            ("%PL", "suffix"),
            ("%AP%", "contains"),
            ("%", "prefix"),
            ("%%", "prefix"),
            ("A%L", "glob"),
            ("A_%", "glob"),
        ];
        for (p, strat) in cases {
            assert_eq!(LikePattern::new(p).unwrap().strategy(), strat, "{p}");
        }
        assert_eq!(LikePattern::sql("AAPL").unwrap().strategy(), "exact");
        assert!(LikePattern::sql("AAPL").unwrap().is_match("AAPL"));
        assert!(!LikePattern::sql("AAPL").unwrap().is_match("AAPLX"));
        assert!(LikePattern::sql("").unwrap().is_match(""));
        assert!(m("AA%", "AAPL") && m("AA%", "AA") && !m("AA%", "BAA"));
        assert!(m("%PL", "AAPL") && !m("%PL", "AAPLX"));
        assert!(m("%AP%", "AAPL") && !m("%AP%", "MSFT"));
        assert!(m("%", "") && m("%", "anything"));
    }

    #[test]
    fn sql_underscore_and_glob() {
        assert!(m("A_PL%", "AAPL"));
        assert!(m("A__L%", "AAPL"));
        assert!(!m("A___L%", "AAPL"));
        assert!(m("%_", "x") && !m("%_", ""));
        assert!(m("____%", "MSFT") && !m("____%", "IBM"));
        assert!(m("A%L", "AL") && m("A%L", "AxxxL") && !m("A%L", "ALx"));
        assert!(m("%a%b%c%", "xxaxxbxxcxx") && !m("%a%b%c%", "cba"));
        assert!(m("a%a%a", "aaa") && !m("a%a%a", "aa"));
        assert!(!m("ab%ba", "aba"), "anchored ends may not overlap");
        assert!(m("ab%ba", "abba") && m("ab%ba", "abxba"));
        assert!(m("%b_d%", "abcde") && !m("%b_d%", "abde"));
        assert!(m("x%_y", "xay") && !m("x%_y", "xy"));
    }

    #[test]
    fn sql_is_unicode_char_aware() {
        assert!(m("Ä_L%", "ÄPL"));
        assert!(m("__L%", "ÄPL"), "_ matches one multibyte char");
        assert!(!m("___L%", "ÄPL"));
        assert!(m("%é", "café") && m("caf_%", "café"));
        assert!(m("%_é", "café"));
        assert!(m("日_%", "日本語") && m("%本_", "日本語") && !m("%本__", "日本語"));
    }

    #[test]
    fn glob_long_inputs_are_linear() {
        let text = "a".repeat(20_000);
        let start = std::time::Instant::now();
        assert!(!m("%a%a%a%a%a%a%a%a%b", &text));
        assert!(!m("%a_a_a_a_a_a_a_a_b%", &text));
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
    }
}
