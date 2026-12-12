use crate::{database::Database, events::decode};
use anyhow::Result;
use serde_json::json;
use uuid::Uuid;

#[test]
fn replay_preserves_original_result_and_counts_each_duplicate() -> Result<()> {
    let mut db = Database::in_memory()?;
    let bytes = serde_json::to_vec(&json!({"event_id":Uuid::new_v4().to_string(),
            "user_id":2,"seq":1,"type":"purchase","produced_at":1,"payload":{}}))?;
    let event = decode(Some(&bytes))?;
    db.write_result(&event, "first", "events", 2, 41)?;
    for offset in [41, 42] {
        db.write_result(&event, "second", "events", 2, offset)?;
    }
    let saved: (u32, String, i64) =
        db.connection()
            .query_row("SELECT count(*),pod,offset FROM results", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
    assert_eq!(saved, (1, "first".into(), 41));
    assert_eq!(
        db.connection()
            .query_row("SELECT value FROM counters", [], |r| r.get::<_, u32>(0))?,
        2
    );
    assert!(decode(None).is_err());
    assert!(decode(Some(b"broken")).is_err());
    Ok(())
}
