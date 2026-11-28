use crate::events::Event;
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use std::time::Duration;

pub(crate) struct Database(Connection);
impl Database {
    pub fn connect() -> Result<Self> {
        Self::initialize(Connection::open("/sink/events.sqlite")?)
    }
    #[cfg(test)]
    pub fn in_memory() -> Result<Self> {
        Self::initialize(Connection::open_in_memory()?)
    }
    fn initialize(db: Connection) -> Result<Self> {
        db.busy_timeout(Duration::from_secs(15))?;
        db.execute_batch(include_str!("../migrations/0001_sink.sql"))?;
        Ok(Self(db))
    }

    pub fn exhausted_reason(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<Option<String>> {
        Ok(self.0.query_row(
            "SELECT reason FROM failures WHERE topic=? AND partition=? AND offset=? AND attempts>=3",
            params![topic, partition, offset],
            |row| row.get(0),
        ).optional()?)
    }

    pub fn record_failure(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        reason: &str,
    ) -> Result<u32> {
        Ok(self.0.query_row(
            "INSERT INTO failures VALUES(?,?,?,1,?)
                    ON CONFLICT(topic,partition,offset) DO UPDATE SET attempts=min(3,attempts+1)
                    RETURNING attempts",
            params![topic, partition, offset, reason],
            |r| r.get(0),
        )?)
    }

    pub fn attempts(&self, partition: i32, offset: i64) -> Result<usize> {
        Ok(self.0.query_row(
            "SELECT attempts FROM failures WHERE topic='events' AND partition=? AND offset=?",
            params![partition, offset],
            |r| r.get(0),
        )?)
    }

    pub fn contains_result(&self, e: &Event, partition: i32, offset: i64) -> Result<bool> {
        Ok(self.0.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM results WHERE event_id=? AND user_id=? AND seq=?
                AND topic='events' AND partition=? AND offset=? AND length(pod)>0
            )",
            params![e.event_id, e.user_id, e.seq, partition, offset],
            |row| row.get(0),
        )?)
    }

    pub fn duplicate_count(&self) -> Result<u64> {
        Ok(self.0.query_row(
            "SELECT value FROM counters WHERE name='discarded_duplicates'",
            [],
            |r| r.get(0),
        )?)
    }

    pub fn write_result(
        &mut self,
        e: &Event,
        pod: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        let tx = self.0.transaction()?;
        let inserted = tx.execute(
            "INSERT INTO results(event_id,user_id,seq,pod,topic,partition,offset)
        VALUES(?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING",
            params![e.event_id, e.user_id, e.seq, pod, topic, partition, offset],
        )?;
        if inserted == 0 {
            tx.execute(
                "UPDATE counters SET value=value+1 WHERE name='discarded_duplicates'",
                [],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    #[cfg(test)]
    pub fn connection(&self) -> &Connection {
        &self.0
    }
}
