use super::{
    json, read_json, Cli, Failure, Format, Guarantee, Result, Value, DENIED, INPUT, OFFLINE,
    REJECTED, STALE, UNKNOWN,
};
use crate::plan::Query;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

pub(super) fn settings(cli: &Cli) -> Result<(String, Option<String>)> {
    if cli.endpoint.is_some() && cli.profile.is_some() {
        return Err(INPUT);
    }
    let mut variable = "VOLTS_TOKEN".to_string();
    let endpoint = if let Some(profile) = &cli.profile {
        let file = cli
            .profiles_file
            .clone()
            .or_else(|| std::env::var_os("VOLTS_PROFILES").map(Into::into))
            .ok_or(INPUT)?;
        let meta = file.symlink_metadata().map_err(|_| INPUT)?;
        if !meta.is_file() {
            return Err(INPUT);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                return Err(INPUT);
            }
        }
        let doc = read_json(&file)?;
        let entry = &doc["profiles"][profile];
        if !entry.as_object().is_some_and(|m| {
            m.keys()
                .all(|k| matches!(k.as_str(), "endpoint" | "tokenEnv"))
        }) {
            return Err(INPUT);
        }
        if let Some(key) = entry.get("tokenEnv") {
            variable = key.as_str().ok_or(INPUT)?.into()
        }
        entry["endpoint"].as_str().ok_or(INPUT)?.to_owned()
    } else {
        cli.endpoint.clone().ok_or(INPUT)?
    };
    let url = url::Url::parse(&endpoint).map_err(|_| INPUT)?;
    if !matches!(url.scheme(), "ws" | "wss")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(INPUT);
    }
    if url.scheme() == "ws"
        && !matches!(url.host(),Some(url::Host::Ipv4(ip)) if ip.is_loopback())
        && !matches!(url.host(),Some(url::Host::Ipv6(ip)) if ip.is_loopback())
        && url.host_str() != Some("localhost")
    {
        return Err(INPUT);
    }
    let key = cli.token_env.as_ref().unwrap_or(&variable);
    if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(INPUT);
    }
    let token = std::env::var(key).ok().filter(|s| !s.is_empty());
    if token.is_none() && (cli.token_env.is_some() || cli.profile.is_some()) {
        return Err(DENIED);
    }
    Ok((url.to_string(), token))
}

pub(super) struct Session {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    pub(super) welcome: Value,
    seq: u64,
}

fn failure(frame: &Value) -> Failure {
    match frame["code"].as_str().unwrap_or_default() {
        "NOT_ENTITLED" | "DENIED" | "FORBIDDEN" | "UNAUTHORIZED" | "ACCESS_DENIED" => DENIED,
        s if s.starts_with("AUTH_") => DENIED,
        "HISTORY_UNAVAILABLE"
        | "GAP"
        | "POLICY_CHANGED"
        | "CURSOR_EXPIRED"
        | "REVISION_CONFLICT" => STALE,
        "DEADLINE_EXCEEDED" | "NOT_LEADER" | "UNAVAILABLE" => OFFLINE,
        "OUTCOME_UNKNOWN" | "REPLICATION_TIMEOUT" | "RECEIPT_TIMEOUT" | "RECEIPT_UNAVAILABLE" => {
            UNKNOWN
        }
        _ => REJECTED,
    }
}

impl Session {
    pub(super) async fn open(
        endpoint: &str,
        token: Option<String>,
        guarantee: Guarantee,
    ) -> Result<Self> {
        let (ws, _) = connect_async(endpoint).await.map_err(|_| OFFLINE)?;
        let mut client = Self {
            ws,
            welcome: Value::Null,
            seq: 0,
        };
        let mut hello = json!({"op":"HELLO","versions":[1],"client":"volts-app-cli","capabilities":["dx_extensions_v1","dx_read_v1","dx_conditional_insert_v1","dx_query_v1","dx_live_query_v1","dx_viewport_v1","dx_changefeed_v1"]});
        if let Some(t) = token {
            hello["token"] = json!(t)
        }
        if matches!(guarantee, Guarantee::LocalDurable) {
            hello["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("strict_receipt"));
        }
        client.welcome = client.request(hello).await?;
        if client.welcome["op"] != "WELCOME" || client.welcome["role"] != "primary" {
            return Err(OFFLINE);
        }
        if matches!(guarantee, Guarantee::LocalDurable) {
            let cap = &client.welcome["extensions"]["strict_receipt"];
            if cap["version"] != 1 || cap["floor"] != "DURABLE" {
                return Err(UNKNOWN);
            }
        }
        Ok(client)
    }

    async fn send(&mut self, v: &Value) -> Result<()> {
        self.ws
            .send(Message::Text(v.to_string()))
            .await
            .map_err(|_| OFFLINE)
    }

    pub(super) async fn next(&mut self) -> Result<Value> {
        loop {
            let frame = self.ws.next().await.ok_or(OFFLINE)?.map_err(|_| OFFLINE)?;
            let Message::Text(text) = frame else { continue };
            let v: Value = serde_json::from_str(&text).map_err(|_| OFFLINE)?;
            match v["op"].as_str() {
                Some("HEARTBEAT") => continue,
                Some("ERROR") => return Err(failure(&v)),
                Some("END" | "GAP" | "RESET") => return Err(STALE),
                Some(_) => return Ok(v),
                None => return Err(OFFLINE),
            }
        }
    }
    pub(super) async fn request(&mut self, mut v: Value) -> Result<Value> {
        self.seq += 1;
        v["rid"] = json!(self.seq.to_string());
        self.send(&v).await?;
        let reply = self.next().await?;
        if reply["rid"] != v["rid"] {
            return Err(OFFLINE);
        }
        Ok(reply)
    }

    pub(super) async fn publish(&mut self, v: &Value, guarantee: Guarantee) -> Result<Value> {
        if v.get("ifAbsent").is_some()
            && self.welcome["extensions"]["dx_conditional_insert_v1"]["version"] != 1
        {
            return Err(REJECTED);
        }
        if !matches!(guarantee, Guarantee::Memory) {
            let info = self
                .request(json!({"op":"DESCRIBE_TOPIC","topic":v["topic"]}))
                .await?;
            if info["mode"] != "journaled" {
                return Err(UNKNOWN);
            }
        }
        self.send(v).await.map_err(|_| UNKNOWN)?;
        let frame = match self.next().await {
            Err(Failure(6, _)) => return Err(UNKNOWN),
            result => result?,
        };
        if frame["rid"] != v["rid"] || frame["op"] != "ACK" {
            return Err(UNKNOWN);
        }
        if !matches!(
            frame["level"].as_str(),
            Some("APPLIED" | "REJECTED" | "UNCHANGED")
        ) {
            return Err(UNKNOWN);
        }
        if frame["level"] != "APPLIED" {
            return Err(REJECTED);
        }
        let enough = match guarantee {
            Guarantee::Memory => true,
            Guarantee::Journaled => {
                matches!(frame["achieved"].as_str(), Some("WRITTEN" | "DURABLE"))
            }
            Guarantee::LocalDurable => frame["achieved"] == "DURABLE",
        };
        if !enough {
            return Err(UNKNOWN);
        }
        Ok(frame)
    }

    pub(super) async fn pages(
        &mut self,
        q: &Query,
        size: u32,
        max: u32,
        fmt: &Format,
    ) -> Result<()> {
        let mut request = q.request("QUERY")?;
        request["pageSize"] = json!(size);
        let mut page = self.request(request).await?;
        let cut = page["cut"].clone();
        let mut rows = Vec::new();
        loop {
            if page["op"] != "QUERY_PAGE" || page["cut"] != cut {
                return Err(STALE);
            }
            let chunk = page["rows"].as_array().ok_or(OFFLINE)?;
            if rows.len() + chunk.len() > max as usize
                || (rows.len() + chunk.len() == max as usize && page["done"] != true)
            {
                return Err(Failure(4, "Result exceeds --max-rows"));
            }
            rows.extend_from_slice(chunk);
            if page["done"] == true {
                break;
            }
            if chunk.is_empty() || !page["cursor"].is_string() {
                return Err(STALE);
            }
            page = self
                .request(json!({"op":"QUERY_NEXT","cursor":page["cursor"]}))
                .await?;
        }
        if matches!(fmt, Format::Jsonl) {
            for row in rows {
                fmt.print(&json!({"cut":cut,"row":row}));
            }
        } else {
            fmt.print(&json!({"cut":cut,"rows":rows}));
        }
        Ok(())
    }

    pub(super) async fn watch(
        &mut self,
        q: &Query,
        limit: u32,
        once: bool,
        moves: &[u32],
        fmt: &Format,
    ) -> Result<()> {
        if !(1..=4096).contains(&limit) {
            return Err(INPUT);
        }
        let mut sub = q.request("SUBSCRIBE_QUERY")?;
        sub["plan"]["limit"] = json!(limit);
        sub["sid"] = json!("cli");
        let accepted = self.request(sub).await?;
        if accepted["op"] != "ACCEPTED" {
            return Err(STALE);
        }
        eprintln!("Output is non-durable. Apply batches only at snapshot or diff end.");
        fmt.print(&accepted);
        let mut offsets = moves.iter();
        let mut revision = 1;
        let mut phase = "SNAPSHOT_END";
        let mut sequence = 0u64;
        loop {
            let frame = self.next().await?;
            if frame["sid"] != "cli" || frame["epoch"] != accepted["epoch"] {
                return Err(STALE);
            }
            if phase == "ACK" && frame["op"] == "ACK" {
                if frame["revision"] != revision
                    || frame["rid"].as_str().and_then(|s| s.parse::<u32>().ok()) != Some(revision)
                {
                    return Err(STALE);
                }
                fmt.print(&frame);
                phase = "QUERY_DIFF_END";
                continue;
            }
            sequence += 1;
            if frame["dseq"].as_str().and_then(|s| s.parse::<u64>().ok()) != Some(sequence) {
                return Err(STALE);
            }
            fmt.print(&frame);
            if !once || frame["op"] != phase || phase == "ACK" {
                continue;
            }
            let Some(offset) = offsets.next() else {
                return Ok(());
            };
            revision += 1;
            let edit = json!({"op":"MODIFY_VIEWPORT","rid":revision.to_string(),"subId":"cli","expectedRevision":revision-1,"offset":offset,"limit":limit});
            self.send(&edit).await?;
            phase = "ACK";
        }
    }

    pub(super) async fn replay(
        &mut self,
        topic: &str,
        after: u64,
        through: u64,
        generation: &str,
        fmt: &Format,
    ) -> Result<()> {
        if through <= after || through - after > 4096 || generation.is_empty() {
            return Err(INPUT);
        }
        let description = self
            .request(json!({"op":"DESCRIBE_TOPIC","topic":topic}))
            .await?;
        if description["generation"] != generation || position(&description["cut"])? < through {
            return Err(STALE);
        }
        let accepted=self.request(json!({"op":"SUBSCRIBE_CHANGES","topic":topic,"sid":"cli","includeAfter":true,"includeBefore":true,
            "after":{"topic":topic,"partition":"0","generation":generation,"offset":after.to_string()}})).await?;
        if accepted["op"] != "ACCEPTED" {
            return Err(STALE);
        }
        for expected in after + 1..=through {
            let frame = self.next().await?;
            if frame["op"] != "CHANGE"
                || frame["sid"] != "cli"
                || frame["epoch"] != accepted["epoch"]
                || frame["generation"] != generation
                || position(&frame)? != expected
            {
                return Err(STALE);
            }
            fmt.print(&frame);
        }
        Ok(())
    }
}

fn position(v: &Value) -> Result<u64> {
    v["offset"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(STALE)
}
