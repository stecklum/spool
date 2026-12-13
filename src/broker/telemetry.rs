pub(crate) mod exporters;
mod history;

use super::{
    configuration::Active,
    now_ms,
    scope::Scope,
    store::inspect::{Reader, TargetSample},
};
use exporters::Signals;
use history::{
    diagnostics_on, overview_bucket_ms, overview_history_on, peak_history_on, persist, value,
};
use rusqlite::{Connection, OpenFlags, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock, atomic::Ordering},
    time::Duration,
};
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;

pub(crate) const INTERVAL: Duration = Duration::from_secs(5);

#[derive(Default, Serialize)]
#[serde(transparent)]
pub(crate) struct RuntimeTelemetry {
    pub(crate) export: crate::config::startup::Export,
    #[serde(skip)]
    pub(crate) signals: Arc<Signals>,
}

pub(super) enum TelemetryError {
    Busy,
    Unavailable,
    Invalid(&'static str),
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DiagnosticQuery {
    pub(super) kind: String,
    pub(super) level: Option<String>,
    pub(super) trace_id: Option<String>,
    pub(super) before: Option<i64>,
    pub(super) component: Option<String>,
    pub(super) from_ms: Option<i64>,
    pub(super) to_ms: Option<i64>,
}

const OVERVIEW_COUNTERS: [&str; 5] = [
    "messages.created",
    "deliveries.completed",
    "deliveries.retries_scheduled",
    "deliveries.dead_lettered",
    "deliveries.lease_lost",
];
#[derive(Default)]
struct Capture {
    last_persisted_at_ms: Option<i64>,
    failed: bool,
}

impl Capture {
    fn status(&self, now: i64) -> &'static str {
        match (self.failed, self.last_persisted_at_ms) {
            (true, _) => "unavailable",
            (false, None) => "initializing",
            (false, Some(last)) if now.saturating_sub(last) > 15_000 => "stale",
            _ => "fresh",
        }
    }
}

#[derive(Clone)]
pub(super) struct Telemetry {
    path: PathBuf,
    reader: Reader,
    signals: Arc<Signals>,
    history_slots: Arc<Semaphore>,
    capture: Arc<RwLock<Capture>>,
    live: Arc<Mutex<BTreeMap<String, TargetSample>>>,
}

impl Telemetry {
    pub(super) fn new(db: &Path, reader: Reader, signals: Arc<Signals>) -> Self {
        let mut path = db.as_os_str().to_owned();
        path.push(".telemetry.sqlite");
        Self {
            path: path.into(),
            reader,
            signals,
            history_slots: Arc::new(Semaphore::new(2)),
            capture: Arc::new(RwLock::new(Capture::default())),
            live: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub(super) async fn live(&self, scope: Scope) -> Result<Value, TelemetryError> {
        let key = scope.key();
        let global = self
            .signals
            .metrics
            .read()
            .ok()
            .and_then(|sample| sample.clone())
            .filter(|sample| now_ms().saturating_sub(sample.time_ms) <= 15_000);
        let time = now_ms();
        let mut target = None;
        let mut sampled = None;
        let mut target_status = None;
        let mut delivery_state = None;
        if key != "broker" {
            let cached = self
                .live
                .lock()
                .map_err(|_| TelemetryError::Unavailable)?
                .get(&key)
                .filter(|sample| time - sample.time_ms < 4_000)
                .cloned();
            let point = match cached {
                Some(cached) => Ok(Some(cached)),
                None => self.reader.target(scope).await,
            };
            target_status = Some(match &point {
                Ok(Some(_)) => "fresh",
                Ok(None) => "missing",
                Err(_) => "unavailable",
            });
            if let Ok(Some(point)) = point {
                let mut live = self.live.lock().map_err(|_| TelemetryError::Unavailable)?;
                if live.len() >= 64 {
                    live.retain(|_, sample| time - sample.time_ms < 10_000);
                }
                if live.len() < 64 {
                    live.insert(key.clone(), point.clone());
                }
                sampled = Some(point.time_ms);
                target = Some(point.counts);
                delivery_state = point.delivery_state;
            }
        }
        Ok(
            json!({"scope":key,"timeMs":time,"global":global,"target":target,"targetAtMs":sampled,"targetStatus":target_status,"deliveryState":delivery_state}),
        )
    }

    pub(super) fn invalidate_targets(&self) {
        if let Ok(mut live) = self.live.lock() {
            live.clear();
        }
    }

    pub(super) async fn run(
        self,
        active: watch::Receiver<Arc<Active>>,
        shutdown: CancellationToken,
    ) {
        let mut ticks = tokio::time::interval(INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut cycle = 0_u64;
        loop {
            tokio::select! {
                _=shutdown.cancelled()=>break,
                _=ticks.tick()=>{},
            }
            cycle += 1;
            let global = self
                .signals
                .metrics
                .read()
                .ok()
                .and_then(|sample| sample.clone());
            let mut rows = Vec::new();
            if let Some(sample) = global.filter(|sample| now_ms() - sample.time_ms <= 15_000) {
                rows.push(("broker".to_owned(), sample.time_ms, json!(sample.values)));
            }
            if cycle.is_multiple_of(3) {
                let scopes = active.borrow().history.clone();
                if let Ok(targets) = self.reader.targets(scopes).await {
                    rows.extend(
                        targets
                            .into_iter()
                            .map(|(key, time, counts)| (key, time, json!(counts))),
                    );
                }
            }
            let events = self
                .signals
                .diagnostics
                .lock()
                .map(|mut queue| queue.drain(..).collect::<Vec<_>>())
                .unwrap_or_default();
            let pending = events.len() as u64;
            let path = self.path.clone();
            let result = tokio::task::spawn_blocking(move || persist(&path, rows, events)).await;
            let succeeded = matches!(result, Ok(Ok(())));
            if let Ok(mut capture) = self.capture.write() {
                capture.failed = !succeeded;
                if succeeded {
                    capture.last_persisted_at_ms = Some(now_ms());
                }
            }
            if !succeeded {
                self.signals.dropped.fetch_add(pending, Ordering::Relaxed);
                super::diagnostics::warn("telemetry", "sidecar_write");
            }
        }
    }

    async fn query<T: Send + 'static>(
        &self,
        work: impl FnOnce(Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, TelemetryError> {
        let permit = self
            .history_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| TelemetryError::Busy)?;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            db.busy_timeout(Duration::from_millis(100))?;
            let deadline = std::time::Instant::now() + Duration::from_secs(1);
            db.progress_handler(1_000, Some(move || std::time::Instant::now() >= deadline))?;
            work(db)
        })
        .await
        .map_err(|_| TelemetryError::Unavailable)?
        .map_err(|_| TelemetryError::Unavailable)
    }

    pub(super) async fn history(
        &self,
        scope: Scope,
        minutes: i64,
        peaks: bool,
    ) -> Result<Value, TelemetryError> {
        let key = scope.key();
        let from = now_ms() - minutes * 60_000;
        let bucket = (minutes * 60_000 / 360).max(if key == "broker" { 5_000 } else { 15_000 });
        self.query(move |db|{
            if peaks {
                return peak_history_on(&db, &key, from, bucket);
            }
            let mut stmt=db.prepare("SELECT time_ms,data FROM samples WHERE scope=?1 AND time_ms IN
                 (SELECT max(time_ms) FROM samples WHERE scope=?1 AND time_ms>=?2 GROUP BY time_ms/?3)
                 ORDER BY time_ms")?;
            let points=stmt.query_map(params![key,from,bucket],|row|Ok(json!({
                "timeMs":row.get::<_,i64>(0)?,"values":value(row.get::<_,String>(1)?)
            })))?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(json!({"scope":key,"fromMs":from,"bucketMs":bucket,"points":points}))
        }).await
    }

    pub(super) async fn overview_history(&self, minutes: i64) -> Result<Value, TelemetryError> {
        let bucket_ms = overview_bucket_ms(minutes)
            .ok_or(TelemetryError::Invalid("Unsupported overview time range."))?;
        let as_of_ms = now_ms();
        self.query(move |db| overview_history_on(&db, as_of_ms, minutes, bucket_ms))
            .await
    }

    pub(super) async fn diagnostics(
        &self,
        query: DiagnosticQuery,
    ) -> Result<Value, TelemetryError> {
        let now = now_ms();
        let capture = {
            let capture = self
                .capture
                .read()
                .map_err(|_| TelemetryError::Unavailable)?;
            let capture = json!({
                "status": capture.status(now),
                "lastPersistedAtMs": capture.last_persisted_at_ms,
                "droppedEvents": self.signals.dropped.load(Ordering::Relaxed),
            });
            capture
        };
        let result = self.query(move |db| diagnostics_on(&db, query, now)).await;
        let mut response = match result {
            Ok(response) => response,
            Err(TelemetryError::Unavailable)
                if matches!(
                    capture["status"].as_str(),
                    Some("initializing" | "unavailable")
                ) =>
            {
                json!({"items":[],"nextBefore":null})
            }
            Err(error) => return Err(error),
        };
        response["capture"] = capture;
        Ok(response)
    }
}
