use super::*;
use crate::named_queues::Command;
use sha2::{Digest, Sha256};

pub(super) const CAP: &str = "dx_queue_v1";

impl Session {
    pub(super) async fn dx_queue(&mut self, mut req: Value, rid: &str) -> Result<(), Fault> {
        if let Some(denied) = self.not_leader(rid).or_else(|| self.replica_write(rid)) {
            self.feed_value(&denied).await;
            return Ok(());
        }
        let credential = self.cred.as_ref().ok_or("NOT_ENTITLED")?;
        let revision = self.state.auth.revision();
        let tenant = self
            .state
            .auth
            .tenant_for(Some(credential))
            .map_err(|_| "NOT_ENTITLED")?;
        let actor = hex::encode(Sha256::digest(
            json!([tenant, credential.principal]).to_string(),
        ));
        let name = string(&req["queue"], 96)?.to_owned();
        ensure(
            name.bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-:".contains(&c)),
        )?;
        let op = string(&req["op"], 24)?;
        let permission = if op == "ENQUEUE" {
            Action::Write
        } else {
            Action::Subscribe
        };
        let scope = format!("queue.{name}");
        if let Some(denied) = self.auth_denial(permission, &scope, rid, None) {
            self.feed_value(&denied).await;
            return Ok(());
        }
        if self.state.disk_pressure.load(Ordering::Relaxed) {
            return Err("DISK_PRESSURE");
        }
        let handle = self.state.queues.get(tenant, name.clone())?;
        let map = req.as_object_mut().ok_or(BAD)?;
        map.remove("rid");
        map.remove("queue");
        ensure(map.get("max").is_none_or(|v| v.as_u64().is_some()))?;
        if let Some(v) = map.get("resultHash") {
            ensure(v.as_str().is_some_and(|s| !s.is_empty() && s.len() <= 128))?;
        }
        ensure(
            map.get("delayMs") != Some(&Value::Null) && map.get("resultHash") != Some(&Value::Null),
        )?;
        let command: Command = serde_json::from_value(req).map_err(|_| BAD)?;
        if let Command::Enqueue {
            job_id, payload, ..
        } = &command
        {
            self.state
                .safety
                .check_document_prepared(&scope, job_id, payload)?;
        }
        let mut reply = handle
            .execute(actor, command, self.state.auth.clone(), revision)
            .await?;
        if self.state.auth.revision() != revision {
            return Err("POLICY_CHANGED");
        }
        reply["op"] = json!("QUEUE_RESULT");
        reply["queue"] = json!(name);
        reply["rid"] = json!(rid);
        self.feed_value(&reply).await;
        Ok(())
    }
}
