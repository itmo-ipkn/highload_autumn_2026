use crate::events::Event;
use anyhow::{Context, Result, ensure};
use rdkafka::{
    ClientConfig, ClientContext, Message, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
    message::DeliveryResult,
    producer::{BaseProducer, BaseRecord, Producer, ProducerContext},
};
use std::{env, time::Duration};

pub(crate) const WAIT: Duration = Duration::from_secs(60);
pub(crate) const GROUP: &str = "events-processor";
fn config() -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set(
        "bootstrap.servers",
        env::var("BROKERS").unwrap_or_else(|_| "broker1:9092,broker2:9092,broker3:9092".into()),
    );
    c
}
pub(crate) fn reader_config(group: &str) -> ClientConfig {
    let mut cfg = config();
    cfg.set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true");
    cfg
}
pub(crate) fn reader(group: &str) -> Result<BaseConsumer> {
    Ok(reader_config(group).create()?)
}
pub(crate) struct DeliveryLog;
impl ClientContext for DeliveryLog {
    fn error(&self, error: KafkaError, reason: &str) {
        eprintln!("Kafka client error: {error}: {reason}");
    }
}
impl ProducerContext for DeliveryLog {
    type DeliveryOpaque = ();
    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        if let Err((err, msg)) = result {
            eprintln!(
                "delivery failed for {} partition {}: {err}",
                msg.topic(),
                msg.partition()
            );
        }
    }
}
pub(crate) type Writer = BaseProducer<DeliveryLog>;
pub(crate) fn writer(id: &str) -> Result<Writer> {
    let p: Writer = config()
        .set("transactional.id", id)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .create_with_context(DeliveryLog)?;
    p.init_transactions(WAIT)?;
    Ok(p)
}
pub(crate) fn send(
    p: &Writer,
    topic: &str,
    part: Option<i32>,
    key: Option<&[u8]>,
    data: &[u8],
) -> Result<()> {
    let mut record = BaseRecord::to(topic).payload(data);
    if let Some(n) = part {
        record = record.partition(n);
    }
    if let Some(k) = key {
        record = record.key(k);
    }
    p.send(record)
        .map_err(|(e, _)| e)
        .with_context(|| format!("enqueue to {topic}"))?;
    Ok(())
}
// Each scan owns one partition and ends at the read-committed EOF.
pub(crate) fn scan(topic: &str, part: i32) -> Result<Vec<(i64, Event)>> {
    let c = reader("audit")?;
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(topic, part, Offset::Beginning)?;
    c.assign(&assignment)?;
    let mut rows = Vec::new();
    loop {
        match c.poll(WAIT).context("scan timed out")? {
            Ok(m) => {
                let mut source_offset = m.offset();
                if topic == "events.dlt" {
                    use rdkafka::message::Headers;
                    let Some(headers) = m.headers() else { continue };
                    let header =
                        |name| headers.iter().find(|v| v.key == name).and_then(|v| v.value);
                    if header("consumer_group") != Some(GROUP.as_bytes()) {
                        continue;
                    }
                    ensure!(header("error_reason").is_some_and(|r| !r.is_empty()));
                    ensure!(header("original_topic") == Some("events".as_bytes()));
                    ensure!(header("original_partition") == Some(part.to_string().as_bytes()));
                    source_offset = std::str::from_utf8(
                        header("original_offset").context("missing original_offset")?,
                    )?
                    .parse()?;
                }
                let e: Event = serde_json::from_slice(m.payload().context("empty record")?)?;
                ensure!(
                    if e.payload["key_mode"] == "none" {
                        m.key().is_none()
                    } else {
                        m.key() == Some(e.user_id.to_string().as_bytes())
                    },
                    "unexpected key"
                );
                rows.push((source_offset, e));
            }
            Err(KafkaError::PartitionEOF(_)) => return Ok(rows),
            Err(e) => return Err(e.into()),
        }
    }
}
