use super::{
    DiagnosticQuery, OVERVIEW_COUNTERS,
    exporters::{Diagnostic, Sample},
    now_ms,
};
use rusqlite::{Connection, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};
const HISTORY_MS: i64 = 86_400_000;
const MAX_SAMPLE_GAP_MS: i64 = 7_500;

// Keep each series' observed peak. Picking one row per interval can erase short incidents.
pub(super) fn peak_history_on(
    db: &Connection,
    scope: &str,
    from: i64,
    bucket: i64,
) -> rusqlite::Result<Value> {
    let mut statement = db.prepare(
        "SELECT time_ms,data FROM samples WHERE scope=?1 AND time_ms>=?2 ORDER BY time_ms",
    )?;
    let mut rows = statement.query(params![scope, from])?;
    let mut points = BTreeMap::<i64, BTreeMap<String, f64>>::new();
    while let Some(row) = rows.next()? {
        let timestamp = row.get::<_, i64>(0)?.div_euclid(bucket) * bucket;
        let data = value(row.get(1)?);
        if let Some(fields) = data.as_object() {
            let peak = points.entry(timestamp).or_default();
            for (key, val) in fields {
                if let Some(val) = val.as_f64() {
                    peak.entry(key.clone())
                        .and_modify(|previous| *previous = previous.max(val))
                        .or_insert(val);
                }
            }
        }
    }
    let points: Vec<_> = points
        .into_iter()
        .map(|(time_ms, values)| Sample { time_ms, values })
        .collect();
    Ok(json!({"scope":scope,"fromMs":from,"bucketMs":bucket,"points":points,"aggregation":"peaks"}))
}

pub(super) fn diagnostics_on(
    db: &Connection,
    query: DiagnosticQuery,
    now: i64,
) -> rusqlite::Result<Value> {
    let from = query
        .from_ms
        .unwrap_or_default()
        .max(now.saturating_sub(HISTORY_MS));
    let mut stmt = db.prepare(
        "SELECT id,time_ms,kind,trace_id,level,data FROM diagnostic
        WHERE kind=?1 AND (?2 IS NULL OR level=?2) AND (?3 IS NULL OR trace_id=?3)
        AND id<?4 AND time_ms>=?5 AND (?6 IS NULL OR time_ms<=?6)
        AND (?7 IS NULL OR json_extract(data, '$.component')=?7)
        ORDER BY id DESC LIMIT 101",
    )?;
    let mut items = stmt
        .query_map(
            params![
                query.kind,
                query.level,
                query.trace_id,
                query.before.unwrap_or(i64::MAX),
                from,
                query.to_ms,
                query.component
            ],
            |row| {
                Ok(json!({
                    "id":row.get::<_,i64>(0)?.to_string(),"timeMs":row.get::<_,i64>(1)?,
                    "kind":row.get::<_,String>(2)?,"traceId":row.get::<_,Option<String>>(3)?,
                    "level":row.get::<_,Option<String>>(4)?,"data":value(row.get::<_,String>(5)?)
                }))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next = if items.len() == 101 {
        items.pop();
        items.last().map(|item| item["id"].clone())
    } else {
        None
    };
    Ok(json!({"items":items,"nextBefore":next}))
}

pub(super) fn overview_bucket_ms(minutes: i64) -> Option<i64> {
    match minutes {
        15 => Some(30_000),
        60 => Some(60_000),
        360 => Some(120_000),
        1440 => Some(300_000),
        _ => None,
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OverviewBucket {
    time_ms: i64,
    first_sample_at_ms: i64,
    last_sample_at_ms: i64,
    has_gaps: bool,
    values: BTreeMap<String, f64>,
}

pub(super) fn overview_history_on(
    db: &Connection,
    as_of_ms: i64,
    minutes: i64,
    bucket_ms: i64,
) -> rusqlite::Result<Value> {
    let from = as_of_ms.div_euclid(bucket_ms) * bucket_ms + bucket_ms - minutes * 60_000;
    let mut statement = db.prepare(
        "SELECT time_ms,data FROM samples WHERE scope='broker' AND time_ms>=?1 AND time_ms<=?2
         ORDER BY time_ms",
    )?;
    let mut rows = statement.query(params![from, as_of_ms])?;
    let mut buckets = BTreeMap::new();
    let mut latest_sample_at_ms = None;
    let count_keys = OVERVIEW_COUNTERS.map(|name| format!("{name}/count"));
    while let Some(row) = rows.next()? {
        let sample_at_ms: i64 = row.get(0)?;
        latest_sample_at_ms = Some(sample_at_ms);
        let time_ms = sample_at_ms.div_euclid(bucket_ms) * bucket_ms;
        let bucket = buckets.entry(time_ms).or_insert_with(|| OverviewBucket {
            time_ms,
            first_sample_at_ms: sample_at_ms,
            last_sample_at_ms: sample_at_ms,
            has_gaps: false,
            values: BTreeMap::new(),
        });
        bucket.has_gaps |= sample_at_ms - bucket.last_sample_at_ms > MAX_SAMPLE_GAP_MS;
        bucket.last_sample_at_ms = sample_at_ms;
        let data = value(row.get(1)?);
        for key in &count_keys {
            if let Some(count) = data[key].as_f64() {
                if let Some(total) = bucket.values.get_mut(key) {
                    *total += count;
                } else {
                    bucket.values.insert(key.clone(), count);
                }
            } else {
                bucket.has_gaps = true;
            }
        }
    }
    Ok(json!({
        "scope": "broker",
        "bucketMs": bucket_ms,
        "asOfMs": as_of_ms,
        "latestSampleAtMs": latest_sample_at_ms,
        "points": buckets.into_values().collect::<Vec<_>>(),
    }))
}

pub(super) fn value(text: String) -> Value {
    serde_json::from_str(&text).unwrap_or(Value::Null)
}

pub(super) fn persist(
    path: &Path,
    rows: Vec<(String, i64, Value)>,
    events: Vec<Diagnostic>,
) -> rusqlite::Result<()> {
    let mut db = Connection::open(path)?;
    db.busy_timeout(Duration::from_millis(200))?;
    db.query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))?;
    db.pragma_update(None, "journal_size_limit", 4_194_304_i64)?;
    db.query_row("PRAGMA max_page_count=65536", [], |row| {
        row.get::<_, i64>(0)
    })?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS samples (
        scope TEXT NOT NULL,time_ms INTEGER NOT NULL,data TEXT NOT NULL, PRIMARY KEY(scope,time_ms)
    ); CREATE INDEX IF NOT EXISTS samples_time ON samples(time_ms);
    CREATE TABLE IF NOT EXISTS diagnostic (
        id INTEGER PRIMARY KEY AUTOINCREMENT,time_ms INTEGER NOT NULL,kind TEXT NOT NULL,
        trace_id TEXT,level TEXT,data TEXT NOT NULL
    ); CREATE INDEX IF NOT EXISTS diagnostic_kind ON diagnostic(kind,id);
    CREATE INDEX IF NOT EXISTS diagnostic_trace ON diagnostic(trace_id,id);
    CREATE INDEX IF NOT EXISTS diagnostic_time ON diagnostic(time_ms);",
    )?;
    let tx = db.transaction()?;
    let cutoff = now_ms() - HISTORY_MS;
    tx.execute("DELETE FROM samples WHERE time_ms<?1", [cutoff])?;
    tx.execute(
        "DELETE FROM diagnostic WHERE time_ms<?1 OR id <= (SELECT max(id) FROM diagnostic)-50000",
        [cutoff],
    )?;
    for (scope, time, value) in rows {
        tx.execute(
            "INSERT OR REPLACE INTO samples(scope,time_ms,data) VALUES (?1,?2,?3)",
            params![scope, time, value.to_string()],
        )?;
    }
    for event in events {
        tx.execute(
            "INSERT INTO diagnostic(time_ms,kind,trace_id,level,data) VALUES(?1,?2,?3,?4,?5)",
            params![
                event.time_ms,
                event.kind,
                event.trace_id,
                event.level,
                event.data.to_string()
            ],
        )?;
    }
    tx.commit()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_preserves_each_series_peak_without_filling_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peaks.sqlite");
        let interval = 240_000;
        let start = now_ms().div_euclid(interval) * interval - 3 * interval;
        persist(
            &path,
            vec![
                (
                    "broker".into(),
                    start + 5_000,
                    json!({"http.server_errors/s": 2, "queue.wait": 1}),
                ),
                (
                    "broker".into(),
                    start + 10_000,
                    json!({"http.server_errors/s": 0, "queue.wait": 3}),
                ),
                (
                    "demo/queue/jobs".into(),
                    start + 10_000,
                    json!({"ready": 20}),
                ),
                (
                    "broker".into(),
                    start + 2 * interval + 5_000,
                    json!({"queue.wait": null}),
                ),
            ],
            vec![],
        )
        .unwrap();
        let db = Connection::open(path).unwrap();
        let history = peak_history_on(&db, "broker", start, interval).unwrap();
        assert_eq!(
            history["points"],
            json!([
                {"timeMs": start, "values": {"http.server_errors/s": 2.0, "queue.wait": 3.0}},
                {"timeMs": start + 2 * interval, "values": {}}
            ])
        );
        assert_eq!(history["aggregation"], "peaks");
    }

    #[test]
    fn overview_history_sums_events_inside_every_bucket_size() {
        let dir = tempfile::tempdir().unwrap();
        let start = now_ms().div_euclid(600_000) * 600_000 - 600_000;
        let count = |publishes| {
            let mut values = json!({});
            for name in OVERVIEW_COUNTERS {
                values[format!("{name}/count")] = json!(0);
            }
            values["messages.created/count"] = json!(publishes);
            values
        };
        for (minutes, bucket_ms) in [(15, 30_000), (60, 60_000), (360, 120_000), (1440, 300_000)] {
            assert_eq!(overview_bucket_ms(minutes), Some(bucket_ms));
            let path = dir.path().join(format!("{minutes}.sqlite"));
            let broker = "broker".to_owned();
            let as_of_ms = start + 2 * bucket_ms + 15_000;
            persist(
                &path,
                vec![
                    (broker.clone(), start - 86_400_000, count(100)),
                    (broker.clone(), start + 5_000, count(3)),
                    (broker.clone(), start + 10_000, count(2)),
                    (broker.clone(), start + 15_000, count(0)),
                    ("demo/queue/jobs".into(), start + 20_000, count(100)),
                    (
                        broker.clone(),
                        start + 2 * bucket_ms + 5_000,
                        json!({"messages.created/s": 0.4}),
                    ),
                    (broker.clone(), start + 2 * bucket_ms + 10_000, count(0)),
                    (broker, as_of_ms + 1, count(100)),
                ],
                vec![],
            )
            .unwrap();
            let db = Connection::open(path).unwrap();
            let history = overview_history_on(&db, as_of_ms, minutes, bucket_ms).unwrap();
            assert_eq!(history["bucketMs"], bucket_ms);
            assert_eq!(history["latestSampleAtMs"], as_of_ms - 5_000);
            let points = history["points"].as_array().unwrap();
            assert_eq!(points.len(), 2);
            assert_eq!(points[0]["timeMs"], start);
            assert_eq!(points[0]["values"]["messages.created/count"], 5.0);
            assert_eq!(points[0]["hasGaps"], false);
            assert_eq!(points[1]["timeMs"], start + 2 * bucket_ms);
            assert_eq!(points[1]["values"]["messages.created/count"], 0.0);
            assert_eq!(points[1]["hasGaps"], true);
        }
        assert_eq!(overview_bucket_ms(30), None);
    }
}
