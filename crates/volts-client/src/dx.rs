//! Single-partition application reads on a negotiated failover session.
use super::failover::{ClientError, FailoverClient};
use serde_json::{json, Value};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Position {
    pub topic: String,
    pub generation: String,
    pub offset: u64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub key: String,
    pub version: u64,
    pub data: Value,
}
#[derive(Debug)]
pub struct Read<T> {
    pub cut: Position,
    pub value: T,
}

fn malformed() -> ClientError {
    ClientError::Rejected(json!({"code":"INVALID_REPLY"}))
}

fn decimal(value: &Value) -> Result<u64, ClientError> {
    let text = value.as_str().ok_or_else(malformed)?;
    text.parse::<u64>()
        .ok()
        .filter(|v| v.to_string() == text)
        .ok_or_else(malformed)
}

impl Position {
    fn parse(topic: &str, v: &Value) -> Result<Self, ClientError> {
        let cut_topic = v["topic"].as_str().unwrap_or("");
        let alias = matches!(
            (topic, cut_topic),
            ("orders", "events") | ("events", "orders")
        );
        if (cut_topic != topic && !alias) || v["partition"] != "0" {
            return Err(malformed());
        }
        let generation = v["generation"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(malformed)?;
        Ok(Self {
            topic: topic.into(),
            generation: generation.into(),
            offset: decimal(&v["offset"])?,
        })
    }
    fn wire(&self) -> Value {
        json!({"topic":self.topic,"partition":"0","generation":self.generation,"offset":self.offset.to_string()})
    }
}

fn parse_row(raw: &Value, cut: &Position) -> Result<Row, ClientError> {
    let key = raw["key"]
        .as_str()
        .filter(|k| !k.is_empty())
        .ok_or_else(malformed)?;
    let version = decimal(&raw["version"])?;
    if version > cut.offset || !raw["data"].is_object() {
        return Err(malformed());
    }
    Ok(Row {
        key: key.into(),
        version,
        data: raw["data"].clone(),
    })
}

fn lookup(item: &Value, key: &str, cut: &Position) -> Result<Option<Row>, ClientError> {
    if item["key"] != key {
        return Err(malformed());
    }
    match (item["found"].as_bool(), item.get("row")) {
        (Some(true), Some(value)) if value["key"] == key => parse_row(value, cut).map(Some),
        (Some(false), None) => Ok(None),
        _ => Err(malformed()),
    }
}

/// Borrows the session so every page and cancellation has one receiver.
pub struct Topic<'a> {
    session: &'a mut FailoverClient,
    topic: String,
}

impl<'a> Topic<'a> {
    pub(crate) fn new(session: &'a mut FailoverClient, topic: String) -> Self {
        Self { session, topic }
    }

    pub async fn get(&mut self, key: &str) -> Result<Read<Option<Row>>, ClientError> {
        self.get_after(key, None).await
    }

    pub async fn get_after(
        &mut self,
        key: &str,
        minimum: Option<&Position>,
    ) -> Result<Read<Option<Row>>, ClientError> {
        let mut request = json!({"op":"GET","topic":self.topic,"key":key});
        if let Some(p) = minimum {
            request["minPosition"] = p.wire()
        }
        let frame = self.session.read_request(request).await?;
        let cut = Position::parse(&self.topic, &frame["cut"])?;
        if minimum.is_some_and(|p| {
            p.generation != cut.generation || p.topic != cut.topic || p.offset > cut.offset
        }) {
            return Err(malformed());
        }
        Ok(Read {
            value: lookup(&frame, key, &cut)?,
            cut,
        })
    }

    pub async fn get_many(&mut self, keys: &[&str]) -> Result<Read<Vec<Option<Row>>>, ClientError> {
        let frame = self
            .session
            .read_request(json!({"op":"GET_MANY","topic":self.topic,"keys":keys}))
            .await?;
        let cut = Position::parse(&self.topic, &frame["cut"])?;
        let items = frame["items"]
            .as_array()
            .filter(|items| items.len() == keys.len())
            .ok_or_else(malformed)?;
        let value = items
            .iter()
            .zip(keys)
            .map(|(item, key)| lookup(item, key, &cut))
            .collect::<Result<_, _>>()?;
        Ok(Read { value, cut })
    }

    pub async fn count(
        &mut self,
        filter: Option<Value>,
        params: Value,
    ) -> Result<Read<u64>, ClientError> {
        let mut request = json!({"op":"COUNT","topic":self.topic,"params":params});
        if let Some(filter) = filter {
            request["filter"] = filter
        }
        let frame = self.session.read_request(request).await?;
        if frame["exact"] != true {
            return Err(malformed());
        }
        Ok(Read {
            value: decimal(&frame["count"])?,
            cut: Position::parse(&self.topic, &frame["cut"])?,
        })
    }

    pub async fn describe(&mut self) -> Result<Value, ClientError> {
        self.session
            .read_request(json!({"op":"DESCRIBE_TOPIC","topic":self.topic}))
            .await
    }

    pub async fn explain(&mut self, plan: Value, params: Value) -> Result<Value, ClientError> {
        self.session
            .read_request(
                json!({"op":"EXPLAIN_QUERY","topic":self.topic,"plan":plan,"params":params}),
            )
            .await
    }

    /// Pull one page at a time. The callback returns false to cancel the retained cursor.
    pub async fn query(
        &mut self,
        plan: Value,
        params: Value,
        page_size: u16,
        receive: impl FnMut(Read<Vec<Row>>) -> bool,
    ) -> Result<(), ClientError> {
        let mut receive = receive;
        self.pages(None, plan, params, page_size, |page| {
            std::future::ready(Ok(receive(page)))
        })
        .await
    }

    /// Ship one page at a time to a bounded channel. At most the channel
    /// capacity plus one decoded page is held here. Consumers must await the
    /// producer's result before treating the final cut as complete.
    /// Dropping the receiver cancels any remaining cursor on this session.
    pub async fn query_into(
        &mut self,
        plan: Value,
        params: Value,
        page_size: u16,
        sink: tokio::sync::mpsc::Sender<Read<Vec<Row>>>,
    ) -> Result<(), ClientError> {
        if sink.is_closed() {
            return Err(ClientError::Rejected(json!({"code":"SINK_CLOSED"})));
        }
        self.pages(None, plan, params, page_size, |page| {
            let result = sink.send(page);
            async move {
                result
                    .await
                    .map(|_| true)
                    .map_err(|_| ClientError::Rejected(json!({"code":"SINK_CLOSED"})))
            }
        })
        .await
    }

    /// Read a complete retained position using the same single-use paging semantics.
    pub async fn as_of(
        &mut self,
        at: &Position,
        plan: Value,
        params: Value,
        page_size: u16,
        receive: impl FnMut(Read<Vec<Row>>) -> bool,
    ) -> Result<(), ClientError> {
        if self.topic != at.topic || at.generation.is_empty() {
            return Err(ClientError::Rejected(json!({"code":"POSITION_MISMATCH"})));
        }
        let mut receive = receive;
        self.pages(Some(at), plan, params, page_size, |page| {
            std::future::ready(Ok(receive(page)))
        })
        .await
    }

    async fn pages<F: std::future::Future<Output = Result<bool, ClientError>>>(
        &mut self,
        at: Option<&Position>,
        plan: Value,
        params: Value,
        page_size: u16,
        mut receive: impl FnMut(Read<Vec<Row>>) -> F,
    ) -> Result<(), ClientError> {
        if !(1..=256).contains(&page_size) {
            return Err(ClientError::Rejected(json!({"code":"INVALID_PAGE_SIZE"})));
        }
        let mut request = json!({"op":"QUERY","topic":self.topic,"plan":plan,"params":params,"pageSize":page_size});
        if let Some(at) = at {
            request["op"] = json!("QUERY_AS_OF");
            request["asOf"] = json!({"generation":at.generation,"offset":at.offset.to_string()});
        }
        let mut identity = None;
        loop {
            let reply = self.session.read_request(request).await?;
            let cut = Position::parse(&self.topic, &reply["cut"])?;
            let id = reply["queryId"]
                .as_str()
                .filter(|value| !value.is_empty())
                .ok_or_else(malformed)?;
            if let Some(at) = at {
                if *at != cut
                    || decimal(&reply["resolvedOffset"])? != cut.offset
                    || decimal(&reply["retentionFloor"])? > cut.offset
                {
                    return Err(malformed());
                }
            }
            if identity.get_or_insert((id.to_owned(), cut.clone())) != &(id.to_owned(), cut.clone())
            {
                return Err(malformed());
            }
            let done = reply["done"].as_bool().ok_or_else(malformed)?;
            if done == reply.get("cursor").is_some() {
                return Err(malformed());
            }
            let rows = reply["rows"]
                .as_array()
                .filter(|rows| rows.len() <= usize::from(page_size))
                .ok_or_else(malformed)?;
            let value = rows
                .iter()
                .map(|row| parse_row(row, &cut))
                .collect::<Result<_, _>>()?;
            let more = receive(Read { cut, value }).await;
            if done {
                return more.map(|_| ());
            }
            if !matches!(more, Ok(true)) {
                let cleanup = self
                    .session
                    .read_request(json!({"op":"QUERY_CANCEL","queryId":id}))
                    .await;
                more?;
                cleanup?;
                return Ok(());
            }
            let cursor = reply["cursor"].as_str().ok_or_else(malformed)?;
            request = json!({"op":"QUERY_NEXT","cursor":cursor});
        }
    }
}
