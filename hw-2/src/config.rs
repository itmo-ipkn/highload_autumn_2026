use anyhow::{Context, Result, bail, ensure};
use std::{env, fmt, time::Duration};

pub(crate) fn event_target() -> Result<usize> {
    Ok(env::var("EVENTS_PER_PRODUCER")
        .unwrap_or_else(|_| "200".into())
        .parse()?)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyMode {
    UserId,
    None,
}
impl fmt::Display for KeyMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::UserId => "user_id",
            Self::None => "none",
        })
    }
}
pub(crate) struct ProducerConfig {
    pub rate: u32,
    pub key_mode: KeyMode,
    pub target: usize,
}
impl ProducerConfig {
    pub fn from_env() -> Result<Self> {
        let rate = env::var("EVENT_RATE")
            .unwrap_or_else(|_| "10".into())
            .parse()
            .context("invalid EVENT_RATE")?;
        ensure!(
            (1..=1_000_000).contains(&rate),
            "EVENT_RATE must be in 1..=1000000"
        );
        let key_mode = match env::var("KEY_MODE").as_deref() {
            Ok("user_id") | Err(env::VarError::NotPresent) => KeyMode::UserId,
            Ok("none") => KeyMode::None,
            other => bail!("invalid KEY_MODE: {other:?}"),
        };
        Ok(Self {
            rate,
            key_mode,
            target: event_target()?,
        })
    }
}
pub(crate) struct ConsumerConfig {
    pub pod: String,
    pub delay: Duration,
}
impl ConsumerConfig {
    pub fn from_env() -> Result<Self> {
        let pod = env::var("HOSTNAME").context("missing pod hostname")?;
        let delay: u64 = env::var("PROCESSING_DELAY_MS")
            .unwrap_or_else(|_| "10".into())
            .parse()
            .context("invalid PROCESSING_DELAY_MS")?;
        ensure!(
            delay < 2_000_000_000,
            "processing delay exceeds Kafka poll interval range"
        );
        Ok(Self {
            pod,
            delay: Duration::from_millis(delay),
        })
    }
}
