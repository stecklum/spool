use std::sync::{self, Arc};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    api,
    config::{self, Config, RepairMode},
    delivery::DeliveryOutcome,
    dispatcher::Dispatcher,
    event::Event,
    event_index::SharedEventIndex,
    journal::{RepairOutcome, recover, repair_trailing_record},
    results::collect_results,
    storage::StorageWriter,
    transport::{ConsoleTransport, DeliveryTransport, HttpTransport},
    worker::{DeliveryWorker, WorkerLimits},
};

const WORKER_COUNT: usize = 3;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    println!("[SPOOL]     Started\n");

    let config = Config::from_env()?;

    let shutdown = CancellationToken::new();
    let (sender, receiver) = mpsc::channel::<Event>(2);
    let (results_sender, results_receiver) = mpsc::channel::<DeliveryOutcome>(4);

    let mut worker_senders = Vec::new();
    let mut worker_handles = Vec::new();

    let transport: Arc<dyn DeliveryTransport> = match &config.delivery {
        config::DeliveryMode::Console => Arc::new(ConsoleTransport),
        config::DeliveryMode::Http { delivery_url } => {
            Arc::new(HttpTransport::new(delivery_url.clone())?)
        }
    };

    let path = std::path::Path::new(&config.journal_path);

    if config.repair == RepairMode::Tail {
        let backup_path = path.with_extension("jsonl.bak");
        if let RepairOutcome::Repaired { removed_bytes } =
            repair_trailing_record(path, &backup_path).await?
        {
            println!("SPOOL | Journal repair\n--------------------------");
            println!("Journal:       {}", path.display());
            println!("Backup:        {}", backup_path.display());
            println!("Removed bytes: {removed_bytes}");
            println!("Status:        Repaired\n");
        }
    }

    let recovered = recover(path).await?;
    let recovered_retries = Arc::new(recovered.retry_schedules);

    let event_index: SharedEventIndex = Arc::new(sync::Mutex::new(recovered.event_index));

    let (storage_handle, writer_handle) =
        StorageWriter::start_writer(path, Arc::clone(&event_index)).await?;
    let results_handle = tokio::spawn(collect_results(results_receiver, storage_handle.clone()));

    for _ in 0..WORKER_COUNT {
        let (sender, receiver) = mpsc::channel::<Event>(1);
        worker_senders.push(sender);
        let worker = DeliveryWorker::new(
            receiver,
            results_sender.clone(),
            WorkerLimits::new(1, 4),
            Arc::clone(&transport),
            storage_handle.clone(),
            Arc::clone(&recovered_retries),
        );
        let worker_handle = tokio::spawn(async move { worker.run().await });
        worker_handles.push(worker_handle);
    }

    drop(results_sender);

    let dispatcher = Dispatcher::new(receiver, worker_senders);
    let dispatcher_handle = tokio::spawn(async move { dispatcher.run().await });

    let next_id = recovered.next_id;
    let replay_events = recovered.events;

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

    let serving_result = async move {
        for event in replay_events {
            sender
                .send(event)
                .await
                .map_err(|_| std::io::Error::other("dispatcher stopped during recovery replay"))?;
        }

        api::run(
            sender,
            server_shutdown,
            storage_handle,
            next_id,
            Arc::clone(&event_index),
            &config,
        )
        .await
    }
    .await;

    let dispatcher_result = dispatcher_handle.await;

    let mut worker_results = Vec::new();
    for handle in worker_handles {
        worker_results.push(handle.await);
    }

    let summary_result = results_handle.await;
    let writer_result = writer_handle.await;

    signal_handle.abort();
    let signal_result = signal_handle.await;

    // Propagate task errors only after every task has been joined.
    writer_result?;
    let summary = summary_result??;
    let forwarded_count = dispatcher_result??;
    for result in worker_results {
        result??;
    }
    if let Err(error) = signal_result
        && !error.is_cancelled()
    {
        return Err(error.into());
    }

    println!("\nSPOOL | Summary\n------------------------");
    println!("  Forwarded:  {:>6}", forwarded_count);
    println!("  Delivered:  {:>6}", summary.delivered());
    println!("  Failed:     {:>6}", summary.failed());

    if shutdown.is_cancelled() {
        println!("\n[SPOOL]     Stopped gracefully");
    }

    serving_result?;

    Ok(())
}
