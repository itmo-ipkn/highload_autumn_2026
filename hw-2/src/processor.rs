use crate::{
    config::ConsumerConfig,
    database::Database,
    events::decode,
    kafka::{GROUP, WAIT, Writer, reader_config, writer},
};
use anyhow::{Context, Result, bail};
use rdkafka::{
    Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, CommitMode, Consumer},
    error::KafkaError,
    message::{BorrowedMessage, Header, OwnedHeaders},
    producer::{BaseRecord, Producer},
};

fn quarantine(c: &BaseConsumer, p: &Writer, m: &BorrowedMessage<'_>, reason: &str) -> Result<()> {
    let headers = OwnedHeaders::new()
        .insert(Header {
            key: "error_reason",
            value: Some(reason),
        })
        .insert(Header {
            key: "original_topic",
            value: Some(m.topic()),
        })
        .insert(Header {
            key: "original_partition",
            value: Some(&m.partition().to_string()),
        })
        .insert(Header {
            key: "original_offset",
            value: Some(&m.offset().to_string()),
        })
        .insert(Header {
            key: "consumer_group",
            value: Some(GROUP),
        });
    let mut record = BaseRecord::to("events.dlt")
        .partition(m.partition())
        .headers(headers);
    if let Some(key) = m.key() {
        record = record.key(key);
    }
    if let Some(data) = m.payload() {
        record = record.payload(data);
    }
    p.begin_transaction()?;
    p.send(record).map_err(|(e, _)| e)?;
    let mut offsets = TopicPartitionList::new();
    offsets.add_partition_offset(m.topic(), m.partition(), Offset::Offset(m.offset() + 1))?;
    p.send_offsets_to_transaction(
        &offsets,
        &c.group_metadata().context("missing group")?,
        WAIT,
    )?;
    p.commit_transaction(WAIT)?;
    Ok(())
}

pub fn run() -> Result<()> {
    let mut db = Database::connect()?;
    let ConsumerConfig { pod, delay } = ConsumerConfig::from_env()?;
    let c: BaseConsumer = reader_config(GROUP)
        .set("session.timeout.ms", "10000")
        .set(
            "max.poll.interval.ms",
            (delay.as_millis() + 300_000).to_string(),
        )
        .create()?;
    let p = writer(&format!("dlt-{pod}"))?;
    c.subscribe(&["events"])?;
    loop {
        let m = match c.poll(WAIT) {
            None | Some(Err(KafkaError::PartitionEOF(_))) => continue,
            Some(r) => r?,
        };
        if let Some(reason) = db.exhausted_reason(m.topic(), m.partition(), m.offset())? {
            quarantine(&c, &p, &m, &reason)?;
            continue;
        }
        std::thread::sleep(delay);
        match decode(m.payload()) {
            Ok(e) => {
                db.write_result(&e, &pod, m.topic(), m.partition(), m.offset())?;
                // Poll drives rebalance callbacks. Finish the synchronous commit before polling again.
                c.commit_message(&m, CommitMode::Sync)?;
            }
            Err(error) => {
                let reason = error.to_string();
                let attempts = db.record_failure(m.topic(), m.partition(), m.offset(), &reason)?;
                bail!(
                    "{}[{}]@{} processing attempt {attempts}/3 failed: {reason}",
                    m.topic(),
                    m.partition(),
                    m.offset()
                );
            }
        }
    }
}
