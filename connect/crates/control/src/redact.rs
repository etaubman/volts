pub fn contains_canary(text: &str, canary: &str) -> bool {
    !canary.is_empty() && text.contains(canary)
}

pub fn redact_text(text: &str, canaries: &[String]) -> String {
    let mut out = text.to_string();
    for canary in canaries {
        if !canary.is_empty() {
            out = out.replace(canary, "[redacted]");
        }
    }
    out
}
