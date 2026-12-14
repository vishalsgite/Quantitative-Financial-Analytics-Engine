use serde_json::Value;
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::time::Instant;

const HISTORY: usize = 8;

fn clock(value: &Value) -> (&str, &str) {
    let text = value.as_str().unwrap().strip_suffix('Z').unwrap();
    // The fixture exports canonical ISO instants. Canonical fractions have no trailing zero groups.
    assert_eq!(text.chars().nth(10), Some('T'));
    text.split_once('.').unwrap_or((text, ""))
}

fn order(observation: &Value) -> ((&str, &str), (&str, &str), &str, i64, i64) {
    let source = &observation["source"];
    (
        clock(&observation["clocks"]["marketAt"]),
        clock(&observation["clocks"]["upstreamPublishedAt"]),
        source["topic"].as_str().unwrap(),
        source["partition"].as_i64().unwrap(),
        source["offset"].as_i64().unwrap(),
    )
}

fn replay(input: &str) -> (usize, usize, usize) {
    let mut histories: HashMap<String, Vec<Value>> = HashMap::new();
    let mut observations = 0;
    let mut queries = 0;
    let mut revisions = 0;
    for line in input.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let key = row["key"].as_str().unwrap();
        if let Some(obs) = row.get("observation") {
            assert_eq!(key, obs["instrument"]["canonicalId"].as_str().unwrap());
            let round_trip: Value =
                serde_json::from_str(&serde_json::to_string(obs).unwrap()).unwrap();
            assert_eq!(*obs, round_trip);
            observations += 1;
            if obs["body"]["kind"] != "quote" {
                revisions += 1;
                continue;
            }
            let history = histories.entry(key.to_owned()).or_default();
            history.push(round_trip);
            history.sort_by(|a, b| order(a).cmp(&order(b)));
            if history.len() > HISTORY {
                history.remove(0);
            }
        } else {
            let observed = histories[key].iter().rev().find(|obs| {
                obs["quality"]["eligible"] == true
                    && clock(&obs["clocks"]["marketAt"]) <= clock(&row["marketCut"])
                    && clock(&obs["clocks"]["knownAt"]) <= clock(&row["knowledgeCut"])
            });
            let status = match observed {
                Some(obs) if clock(&obs["clocks"]["marketAt"]) < clock(&row["freshFrom"]) => {
                    "STALE_INPUT"
                }
                Some(_) => "ACCEPTED",
                None => "MISSING_REFERENCE",
            };
            assert_eq!(
                observed.map(|obs| &obs["id"]).unwrap_or(&Value::Null),
                &row["selected"]
            );
            assert_eq!(status, row["status"].as_str().unwrap());
            queries += 1;
        }
    }
    (observations, queries, revisions)
}

fn main() -> std::io::Result<()> {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    assert_eq!(
        arguments.len(),
        2,
        "usage: qfae-timeline-probe CORPUS NEW_LOG"
    );
    let source = fs::read_to_string(&arguments[0])?;
    let start = Instant::now();
    let first = replay(&source);
    let replay_ms = start.elapsed().as_secs_f64() * 1000.0;
    let durable = Instant::now();
    let mut log = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&arguments[1])?;
    log.write_all(source.as_bytes())?;
    log.sync_all()?;
    drop(log);
    let persisted = fs::read_to_string(&arguments[1])?;
    assert_eq!(persisted, source);
    assert_eq!(replay(&persisted), first);
    println!(
        "RUST_TIMELINE observations={} queries={} non_quote_bodies_roundtripped={} bytes={} replay_ms={:.3} fsync_reopen_and_replay_ms={:.3}",
        first.0, first.1, first.2, source.len(), replay_ms, durable.elapsed().as_secs_f64() * 1000.0,
    );
    Ok(())
}
