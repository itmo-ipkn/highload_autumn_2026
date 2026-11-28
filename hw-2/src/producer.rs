use crate::{
    config::{KeyMode, ProducerConfig},
    events::{Event, EventType},
    kafka::{WAIT, scan, send, writer},
};
use anyhow::{Context, Result, ensure};
use rdkafka::producer::Producer;
use serde_json::json;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

static STOP: AtomicBool = AtomicBool::new(false);

pub fn run(part: i32) -> Result<()> {
    ensure!((0..3).contains(&part));
    ctrlc::set_handler(|| STOP.store(true, Ordering::Release))?;
    let ProducerConfig {
        rate,
        key_mode: mode,
        target,
    } = ProducerConfig::from_env()?;
    let interval = Duration::from_secs(1) / rate;
    let p = writer(&format!("generator-{part}"))?;
    let mut i = 0;
    for partition in 0..3 {
        i += scan("events", partition)?
            .iter()
            .filter(|(_, e)| e.user_id % 3 == part as usize)
            .count();
    }
    eprintln!("producer {part}: starting at {i}, target {target}, rate {rate}/s, key {mode}");
    let mut next = Instant::now();
    while i < target && !STOP.load(Ordering::Acquire) {
        p.begin_transaction()?;
        for _ in 0..10 {
            std::thread::sleep(next.saturating_duration_since(Instant::now()));
            if i == target || STOP.load(Ordering::Acquire) {
                break;
            }
            next = Instant::now() + interval;
            let user = (i % 4) * 3 + part as usize;
            let e = Event {
                event_id: Uuid::new_v4().to_string(),
                user_id: user,
                r#type: [
                    EventType::PageView,
                    EventType::AddToCart,
                    EventType::Purchase,
                ][i % 3],
                seq: i / 4 + 1,
                produced_at: SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64,
                payload: json!({"poison": i%50 == 49, "producer": part, "key_mode": mode.to_string()}),
            };
            send(
                &p,
                "events",
                (mode == KeyMode::UserId).then_some(part),
                (mode == KeyMode::UserId).then_some(user.to_string().as_bytes()),
                &serde_json::to_vec(&e)?,
            )?;
            i += 1;
        }
        p.commit_transaction(WAIT)
            .context("commit producer batch")?;
    }
    p.flush(WAIT).context("flush before exit")?;
    eprintln!("producer {part}: drained at {i} committed events");
    Ok(())
}
