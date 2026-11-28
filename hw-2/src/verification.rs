use crate::{
    config::event_target,
    database::Database,
    kafka::{GROUP, WAIT, reader, scan},
};
use anyhow::{Result, ensure};
use rdkafka::{Offset, TopicPartitionList, consumer::Consumer};
use std::collections::HashSet;
use uuid::Uuid;

pub fn run() -> Result<()> {
    let c = reader(GROUP)?;
    let mut ids = HashSet::new();
    let db = Database::connect()?;
    let target = event_target()?;
    let mut sequences: Vec<HashSet<usize>> = (0..12).map(|_| HashSet::new()).collect();
    let mut last_keyed = [0; 12];
    let mut poison_count = 0;
    for part in 0..3 {
        let rows = scan("events", part)?;
        let mut poison = Vec::new();
        for (offset, e) in &rows {
            ensure!(e.user_id < 12 && e.payload["producer"] == e.user_id % 3);
            ensure!(
                ids.insert(Uuid::parse_str(&e.event_id)?) && sequences[e.user_id].insert(e.seq)
            );
            if e.payload["key_mode"] != "none" {
                ensure!(e.user_id % 3 == part as usize && e.seq > last_keyed[e.user_id]);
                last_keyed[e.user_id] = e.seq;
            }
            ensure!(e.produced_at > 0);
            if e.payload["poison"] == true {
                let attempts = db.attempts(part, *offset)?;
                ensure!(attempts == 3);
                poison.push((*offset, serde_json::to_value(e)?));
            } else {
                ensure!(
                    db.contains_result(e, part, *offset)?,
                    "sink missing event {}",
                    e.event_id
                );
            }
        }
        poison_count += poison.len();
        let mut offsets = TopicPartitionList::new();
        offsets.add_partition("events", part);
        let committed = c.committed_offsets(offsets, WAIT)?;
        ensure!(
            rows.is_empty()
                || matches!(committed.elements()[0].offset(),Offset::Offset(n) if n>rows.last().map_or(-1, |r| r.0)),
            "partition {part} still processing"
        );
        let dlt = scan("events.dlt", part)?;
        let actual = dlt
            .iter()
            .map(|(offset, e)| serde_json::to_value(e).map(|value| (*offset, value)))
            .collect::<Result<Vec<_>, _>>()?;
        ensure!(actual == poison, "incorrect DLT in partition {part}");
    }
    for (user, seen) in sequences.iter().enumerate() {
        let expected = target / 4 + usize::from(user / 3 < target % 4);
        ensure!(
            seen.len() == expected && (1..=expected).all(|n| seen.contains(&n)),
            "incomplete sequence for user {user}"
        );
    }
    let duplicates = db.duplicate_count()?;
    println!("Discarded duplicate sink writes: {duplicates}");
    ensure!(poison_count == (target / 50) * 3);
    println!(
        "Verified {} events, 12 user streams, {poison_count} dead letters and group offsets.",
        ids.len()
    );
    Ok(())
}
