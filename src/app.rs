use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{event::Event, producer::produce_events, worker::DeliveryWorker};

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    println!("SPOOL started\n");

    let (sender, receiver) = mpsc::channel::<Event>(2);

    let system_sender = sender.clone();
    let billing_sender = sender.clone();
    let orders_sender = sender.clone();

    drop(sender);

    let shutdown = CancellationToken::new();

    let worker = DeliveryWorker::new(receiver);
    let worker_handle = tokio::spawn(async move { worker.run().await });

    let system_events = vec![
        Event::new(1, "user.created"),
        Event::new(2, "user.updated"),
        Event::new(7, "simulation.reject"),
        Event::new(8, "simulation.flaky"),
        Event::new(9, "simulation.unavailable"),
        Event::new(10, "simulation.timeout"),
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
                println!("Shutdown requested");
                signal_shutdown.cancel();
            }
            Err(error) => {
                eprintln!("Failed to listen for Ctrl+C: {error}");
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

    let outcomes = worker_handle.await??;

    let producers = vec![system_producer, billing_producer, orders_producer];

    let mut queued_count = 0;

    for producer in producers {
        queued_count += producer.await??;
    }

    signal_handle.abort();

    let delivered_count = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, Ok(receipt) if receipt.is_delivered()))
        .count();
    let failed_count = outcomes.iter().filter(|outcome| outcome.is_err()).count();

    for outcome in &outcomes {
        match outcome {
            Ok(receipt) => println!("Final receipt for event #{}", receipt.event_id()),
            Err(error) => eprintln!("Delivery failed: {error}"),
        }
    }

    println!("\n------------------------------------\n");
    println!("Events queued: {queued_count}");
    println!("Events delivered: {delivered_count}");
    println!("Events failed to deliver: {failed_count}");

    if shutdown.is_cancelled() {
        println!("\nSPOOL stopped gracefully");
    }

    Ok(())
}
