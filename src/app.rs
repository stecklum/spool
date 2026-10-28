use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    delivery::DeliveryOutcome,
    dispatcher::Dispatcher,
    event::Event,
    producer::produce_events,
    results::collect_results,
    transport::{ConsoleTransport, DeliveryTransport},
    worker::{DeliveryWorker, WorkerLimits},
};

const WORKER_COUNT: usize = 3;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    println!("[SPOOL]     Started\n");

    let (sender, receiver) = mpsc::channel::<Event>(2);
    let (results_sender, results_receiver) = mpsc::channel::<DeliveryOutcome>(4);

    let results_handle = tokio::spawn(collect_results(results_receiver));

    let system_sender = sender.clone();
    let billing_sender = sender.clone();
    let orders_sender = sender.clone();

    drop(sender);

    let shutdown = CancellationToken::new();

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

    let system_events = vec![
        Event::new(1, "user.created"),
        Event::new(2, "user.updated"),
        Event::new(7, "user.deleted"),
        Event::new(8, "user.verified"),
        Event::new(9, "account.suspended"),
        Event::new(10, "notification.created"),
    ];

    let billing_events = vec![
        Event::new(3, "invoice.created"),
        Event::new(4, "invoice.paid"),
    ];

    let orders_events = vec![
        Event::new(5, "order.placed"),
        Event::new(6, "order.shipped"),
    ];

    let system_shutdown = shutdown.clone();
    let billing_shutdown = shutdown.clone();
    let orders_shutdown = shutdown.clone();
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

    let system_producer = tokio::spawn(async move {
        produce_events("System", system_events, system_sender, system_shutdown).await
    });

    let billing_producer = tokio::spawn(async move {
        produce_events("Billing", billing_events, billing_sender, billing_shutdown).await
    });

    let orders_producer = tokio::spawn(async move {
        produce_events("Orders", orders_events, orders_sender, orders_shutdown).await
    });

    let forwarded_count = dispatcher_handle.await??;

    for handle in worker_handles {
        handle.await??;
    }

    let summary = results_handle.await?;

    let producers = vec![system_producer, billing_producer, orders_producer];

    let mut queued_count = 0;

    for producer in producers {
        queued_count += producer.await??;
    }

    signal_handle.abort();

    println!("\nSPOOL | Summary\n------------------------");
    println!("  Queued:     {:>6}", queued_count);
    println!("  Forwarded:  {:>6}", forwarded_count);
    println!("  Delivered:  {:>6}", summary.delivered());
    println!("  Failed:     {:>6}", summary.failed());

    if shutdown.is_cancelled() {
        println!("\n[SPOOL]     Stopped gracefully");
    }

    Ok(())
}
