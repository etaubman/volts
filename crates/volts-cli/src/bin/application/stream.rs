//! Explicit-source topic watch. Never use a viewport or generated rows here.
use super::{json, plan::Query, read_json, Failure, Result, Session, Value, INPUT, STALE};
use std::{collections::HashSet, io::Write, path::PathBuf};

const PIPE: Failure = Failure(9, "Incomplete output: stdout closed");
const LIMIT: Failure = Failure(10, "Incomplete output: watch budget exceeded");

#[derive(clap::Args)]
pub(super) struct Options {
    /// Use a normal topic subscription and versioned JSONL. Requires --endpoint and --format jsonl.
    #[arg(long)]
    pub stream: bool,
    /// Continue after snapshot or replay completion, until cancellation or deadline.
    #[arg(long, requires = "stream", conflicts_with = "snapshot_only")]
    follow: bool,
    /// Explicit downstream-processed bookmark JSON with source and decimal offset.
    #[arg(long, requires = "follow")]
    resume: Option<PathBuf>,
    /// Stop successfully after this many live changes following initialization.
    #[arg(long, requires = "follow", value_parser = clap::value_parser!(u64).range(1..))]
    changes: Option<u64>,
    /// Maximum initialization pages (ROWS or replay change frames).
    #[arg(long, requires = "stream", value_parser = clap::value_parser!(u32).range(1..=100000))]
    max_pages: Option<u32>,
    /// Serialized initialization budget, also the maximum live frame size.
    #[arg(long, requires = "stream", value_parser = clap::value_parser!(u32).range(1024..=134217728))]
    max_bytes: Option<u32>,
}

fn decimal(value: &Value) -> Result<u64> {
    let text = value.as_str().ok_or(STALE)?;
    let n = text.parse::<u64>().map_err(|_| STALE)?;
    if n.to_string() != text {
        return Err(STALE);
    }
    Ok(n)
}

fn emit(out: &mut impl Write, frame: &Value) -> Result<()> {
    out.write_all(b"{\"version\":1,\"frame\":")
        .map_err(|_| PIPE)?;
    serde_json::to_writer(&mut *out, frame).map_err(|_| PIPE)?;
    out.write_all(b"}").map_err(|_| PIPE)?;
    out.write_all(b"\n")
        .and_then(|_| out.flush())
        .map_err(|_| PIPE)
}

struct Initial {
    after: Option<u64>,
    cut: Option<u64>,
    last: u64,
    count: u64,
    keys: HashSet<String>,
    pages: u32,
    remaining: usize,
    frames: Vec<Value>,
}

impl Initial {
    fn new(after: Option<u64>, pages: u32, remaining: usize) -> Self {
        Self {
            after,
            cut: None,
            last: after.unwrap_or(0),
            count: 0,
            keys: HashSet::new(),
            pages,
            remaining,
            frames: Vec::new(),
        }
    }

    // No bytes from an incomplete snapshot are exposed to downstream readers.
    fn stage(&mut self, frame: Value) -> Result<bool> {
        self.remaining = self
            .remaining
            .checked_sub(frame.to_string().len())
            .ok_or(LIMIT)?;
        let mut end = false;
        match (self.after, self.cut, frame["op"].as_str().ok_or(STALE)?) {
            (None, None, "SNAPSHOT_BEGIN") => self.cut = Some(decimal(&frame["cut"]["0"])?),
            (Some(after), None, "REPLAY_BEGIN") => {
                let cut = decimal(&frame["through"]["0"])?;
                if decimal(&frame["from"]["0"])? != after || after > cut {
                    return Err(STALE);
                }
                self.cut = Some(cut);
            }
            (None, Some(cut), "ROWS") => {
                self.pages = self.pages.checked_sub(1).ok_or(LIMIT)?;
                for row in frame["rows"].as_array().ok_or(STALE)? {
                    let key = row["key"].as_str().ok_or(STALE)?;
                    if key.is_empty()
                        || !row["data"].is_object()
                        || decimal(&row["version"])? > cut
                        || !self.keys.insert(key.to_owned())
                    {
                        return Err(STALE);
                    }
                    self.count += 1;
                }
            }
            (Some(_), Some(cut), "UPSERT" | "REMOVE") => {
                self.pages = self.pages.checked_sub(1).ok_or(LIMIT)?;
                self.last = change(&frame, self.last)?;
                if self.last > cut {
                    return Err(STALE);
                }
                self.count += 1;
            }
            (None, Some(cut), "SNAPSHOT_END") | (Some(_), Some(cut), "REPLAY_END") => {
                let field = if self.after.is_some() {
                    "through"
                } else {
                    "cut"
                };
                if decimal(&frame[field]["0"])? != cut || decimal(&frame["count"])? != self.count {
                    return Err(STALE);
                }
                end = true;
            }
            _ => return Err(STALE),
        }
        self.frames.push(frame);
        Ok(end)
    }
}

fn change(frame: &Value, last: u64) -> Result<u64> {
    let offset = decimal(&frame["offset"])?;
    if offset <= last
        || frame["key"].as_str().is_none_or(str::is_empty)
        || (frame["op"] == "UPSERT" && !frame["data"].is_object())
    {
        return Err(STALE);
    }
    Ok(offset)
}

fn processed(bookmark: &Value, source: &Value) -> Result<u64> {
    if bookmark["version"] != 1 || bookmark["source"] != *source {
        return Err(STALE);
    }
    decimal(&bookmark["offset"])
}

pub(super) async fn run(
    session: &mut Session,
    endpoint: &str,
    query: &Query,
    once: bool,
    opt: &Options,
) -> Result<()> {
    if once == opt.follow {
        return Err(INPUT);
    }
    let (topic, filter) = query.stream_source()?;
    let mut sub =
        json!({"op":"SUBSCRIBE","sid":"watch","topic":topic,"where":filter,"mode":"snapshot_live"});
    if filter.is_empty() {
        sub.as_object_mut().unwrap().remove("where");
    }
    let saved = opt.resume.as_deref().map(read_json).transpose()?;
    if let Some(bookmark) = &saved {
        if bookmark["source"]["endpoint"] != endpoint
            || bookmark["source"]["topic"] != topic
            || bookmark["source"]["filter"] != filter
        {
            return Err(STALE);
        }
        decimal(&bookmark["offset"])?;
        sub["bookmark"] = bookmark["offset"].clone();
        sub.as_object_mut().unwrap().remove("mode");
    }
    // Session owns the sole socket reader from HELLO onwards. request consumes
    // just the correlated ACCEPTED, leaving even immediate ROWS queued.
    let accepted = session.request(sub).await?;
    if accepted["op"] != "ACCEPTED"
        || accepted["sid"] != "watch"
        || !accepted["epoch"].is_u64()
        || accepted["generation"].is_null()
    {
        return Err(STALE);
    }
    let source = json!({"endpoint":endpoint,"topic":topic,"filter":filter,"generation":accepted["generation"],"topicId":accepted["topicId"],
      "principal":session.welcome["principal"],"authRevision":session.welcome["authRevision"],"policyEpoch":session.welcome["policyEpoch"]});
    let after = saved.as_ref().map(|v| processed(v, &source)).transpose()?;
    let max = opt.max_bytes.unwrap_or(16 * 1024 * 1024) as usize;
    let mut stage = Initial::new(after, opt.max_pages.unwrap_or(4096), max);
    let mut seq = 0;
    let mut live = 0;
    let mut out = std::io::stdout().lock();
    eprintln!("Output is non-durable. Save only downstream-processed positions.");
    let mut next = async || {
        let frame = session.next().await?;
        seq += 1;
        if frame["sid"] != "watch"
            || frame["epoch"] != accepted["epoch"]
            || decimal(&frame["dseq"])? != seq
        {
            return Err(STALE);
        }
        Ok(frame)
    };
    while !stage.stage(next().await?)? {}
    let mut through = stage.cut.ok_or(STALE)?;
    emit(&mut out, &json!({"op":"SOURCE","source":source}))?;
    for frame in &stage.frames {
        emit(&mut out, frame)?;
    }
    drop(stage);
    while opt.follow && opt.changes != Some(live) {
        let frame = next().await?;
        if frame.to_string().len() > max {
            return Err(LIMIT);
        }
        match frame["op"].as_str() {
            Some("UPSERT" | "REMOVE") => {
                through = change(&frame, through)?;
                live += 1;
            }
            Some("PROGRESS") => {
                let position = decimal(&frame["through"]["0"])?;
                if position < through {
                    return Err(STALE);
                }
                through = position;
            }
            _ => return Err(STALE),
        }
        emit(&mut out, &frame)?;
    }
    emit(
        &mut out,
        &json!({"op":"END","status":"complete","offset":through.to_string()}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    const LARGE: &str = "9007199254740993";

    #[test]
    fn stages_until_matching_end_with_decimal_positions() {
        let mut init = Initial::new(None, 1, 2048);
        assert!(!init
            .stage(json!({"op":"SNAPSHOT_BEGIN","cut":{"0":LARGE}}))
            .unwrap());
        assert!(!init
            .stage(json!({"op":"ROWS","rows":[{"key":"a","version":LARGE,"data":{}}]}))
            .unwrap());
        assert!(init
            .stage(json!({"op":"SNAPSHOT_END","cut":{"0":LARGE},"count":"1"}))
            .unwrap());
        let mut buf = Vec::new();
        emit(&mut buf, &init.frames[0]).unwrap();
        let line: Value = serde_json::from_slice(&buf).unwrap();
        assert_eq!(line["version"], 1);
        assert_eq!(line["frame"]["cut"]["0"], LARGE);
    }

    #[test]
    fn refuses_truncation_duplicate_rows_and_oversized_batches() {
        let begin = json!({"op":"SNAPSHOT_BEGIN","cut":{"0":"5"}});
        let row = json!({"op":"ROWS","rows":[{"key":"a","version":"5","data":{}}]});
        let mut init = Initial::new(None, 2, 4096);
        init.stage(begin.clone()).unwrap();
        init.stage(row.clone()).unwrap();
        assert!(init.stage(row.clone()).is_err());
        let mut init = Initial::new(None, 0, 4096);
        init.stage(begin.clone()).unwrap();
        assert_eq!(init.stage(row).unwrap_err().0, 10);
        assert!(init
            .stage(json!({"op":"SNAPSHOT_END","cut":{"0":"5"},"count":"1"}))
            .is_err());
        assert_eq!(Initial::new(None, 1, 1).stage(begin).unwrap_err().0, 10);
    }

    #[test]
    fn requires_matching_subscription_identity_and_processed_decimal() {
        let source = json!({"topic":"orders","generation":"g","filter":"x","principal":"reader"});
        let mut saved = json!({"version":1,"source":source,"offset":LARGE});
        assert_eq!(processed(&saved, &source).unwrap(), 9007199254740993);
        saved["source"]["principal"] = json!("other");
        assert!(processed(&saved, &source).is_err());
        assert!(decimal(&json!(9)).is_err());
        let mut init = Initial::new(Some(5), 2, 4096);
        assert!(init
            .stage(json!({"op":"REPLAY_BEGIN","from":{"0":"4"},"through":{"0":"9"}}))
            .is_err());
        init.stage(json!({"op":"REPLAY_BEGIN","from":{"0":"5"},"through":{"0":"9"}}))
            .unwrap();
        init.stage(json!({"op":"REMOVE","key":"a","offset":"6"}))
            .unwrap();
        assert!(init
            .stage(json!({"op":"REPLAY_END","through":{"0":"9"},"count":"1"}))
            .unwrap());
    }

    #[test]
    fn propagates_short_writes_without_success() {
        let mut out = &mut [0u8; 4][..];
        assert_eq!(emit(&mut out, &json!({"op":"END"})).unwrap_err().0, 9);
    }
}
