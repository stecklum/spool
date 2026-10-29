use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    api,
    delivery::DeliveryOutcome,
    dispatcher::Dispatcher,
    event::Event,
    results::collect_results,
    transport::{ConsoleTransport, DeliveryTransport},
    worker::{DeliveryWorker, WorkerLimits},
};

const WORKER_COUNT: usize = 3;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    println!("[SPOOL]     Started\n");

    let shutdown = CancellationToken::new();
    let (sender, receiver) = mpsc::channel::<Event>(2);
    let (results_sender, results_receiver) = mpsc::channel::<DeliveryOutcome>(4);

    let results_handle = tokio::spawn(collect_results(results_receiver));

    let mut worker_senders = Vec::new();
    let mut worker_handles = Vec::new();

    let transport: Arc<dyn DeliveryTransport> = Arc::new(ConsoleTransport);

    for _ in 0..WORKER_COUNT {
        let (sender, receiver) = mpsc::channel::<Event>(1);
        worker_senders.push(sender);
        let worker = DeliveryWorker::new(
            receiver,
            results_sender.clone(),
            WorkerLimits::new(1, 4),
            Arc::clone(&transport),
        );
        let worker_handle = tokio::spawn(async move { worker.run().await });
        worker_handles.push(worker_handle);
    }

    drop(results_sender);

    let dispatcher = Dispatcher::new(receiver, worker_senders);
    let dispatcher_handle = tokio::spawn(async move { dispatcher.run().await });
    let signal_shutdown = shutdown.clone();

    let signal_handle = tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {
                println!("[SPOOL]     Shutdown requested; draining accepted events");
                signal_shutdown.cancel();
            }
            Err(error) => {
                eprintln!("[ERROR]     Failed to listen for Ctrl+C: {error}");
            }
        }
    });

    let server_shutdown = shutdown.clone();
    let server_result = api::run(sender, server_shutdown).await;

    let forwarded_count = dispatcher_handle.await??;

    for handle in worker_handles {
        handle.await??;
    }

    let summary = results_handle.await?;

    signal_handle.abort();

    println!("\nSPOOL | Summary\n------------------------");
    println!("  Forwarded:  {:>6}", forwarded_count);
    println!("  Delivered:  {:>6}", summary.delivered());
    println!("  Failed:     {:>6}", summary.failed());

    if shutdown.is_cancelled() {
        println!("\n[SPOOL]     Stopped gracefully");
    }

    server_result?;

    Ok(())
}
