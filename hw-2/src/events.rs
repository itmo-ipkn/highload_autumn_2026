use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EventType {
    PageView,
    AddToCart,
    Purchase,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Event {
    pub(crate) event_id: String,
    pub(crate) user_id: usize,
    pub(crate) r#type: EventType,
    pub(crate) seq: usize,
    pub(crate) produced_at: u64,
    pub(crate) payload: Value,
}

pub(crate) fn decode(bytes: Option<&[u8]>) -> Result<Event> {
    let mut e: Event = serde_json::from_slice(bytes.context("missing payload")?)?;
    e.event_id = Uuid::parse_str(&e.event_id)?.to_string();
    ensure!(
        i64::try_from(e.user_id).is_ok() && i64::try_from(e.seq).is_ok(),
        "user_id or seq exceeds sink integer range"
    );
    ensure!(
        e.seq > 0 && e.payload.is_object(),
        "invalid sequence or payload"
    );
    ensure!(e.payload["poison"] != true, "injected poison event");
    Ok(e)
}
