use anyhow::{Context, Result, bail};
use hw2_events::{processor, producer, verification};
use std::env;

fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("produce") => producer::run(args.next().context("missing shard")?.parse()?),
        Some("consume") => processor::run(),
        Some("verify") => verification::run(),
        Some("report") => verification::report(),
        _ => bail!("expected produce SHARD, consume or verify"),
    }
}
