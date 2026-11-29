use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::mpsc;

use super::*;

#[tokio::test(start_paused = true)]
async fn statistics_sampler_preserves_freshness_and_shutdown() {
    let shutdown = CancellationToken::new();
    let statistics = Statistics::enabled();
    assert_eq!(Statistics::default().response()["status"], "disabled");
    assert_eq!(statistics.response()["status"], "unavailable");
    let (events, mut started) = mpsc::unbounded_channel();
    let counter = Arc::new(AtomicUsize::new(0));
    let sampler = tokio::spawn(
        statistics
            .clone()
            .sample_loop(shutdown.clone(), move |stop| {
                let (allow, gate) = std::sync::mpsc::channel();
                let index = counter.fetch_add(1, Ordering::Relaxed);
                events.send((index, allow)).unwrap();
                move || {
                    gate.recv().unwrap();
                    assert_eq!(stop.is_cancelled(), index == 2);
                    if index == 1 {
                        Err(StoreError::StatisticsInterrupted)
                    } else {
                        Ok((1000 + index as i64, Vec::new()))
                    }
                }
            }),
    );

    let (index, release) = started.recv().await.unwrap();
    assert_eq!(index, 0);
    release.send(()).unwrap();
    while statistics.response()["status"] == "unavailable" {
        tokio::task::yield_now().await;
    }
    assert_eq!(statistics.response()["sampledAtUnixMs"], 1000);
    let (index, release) = started.recv().await.unwrap();
    assert_eq!(index, 1);
    tokio::time::advance(MAX_AGE).await;
    assert_eq!(statistics.response()["status"], "stale");
    assert!(started.try_recv().is_err());
    release.send(()).unwrap();
    let (index, release) = started.recv().await.unwrap();
    assert_eq!(index, 2);
    assert_eq!(statistics.response()["sampledAtUnixMs"], 1000);
    shutdown.cancel();
    tokio::task::yield_now().await;
    assert!(!sampler.is_finished());
    release.send(()).unwrap();
    sampler.await.unwrap().unwrap();
    assert_eq!(statistics.response()["sampledAtUnixMs"], 1000);
    assert!(started.try_recv().is_err());
}
