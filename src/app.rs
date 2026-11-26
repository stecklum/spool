use std::sync::{self, Arc};

use opentelemetry::{KeyValue, global};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    api,
    broker::runtime::run_broker,
    config::{self, AppMode, Config, RepairMode},
    delivery::DeliveryOutcome,
    dispatcher::Dispatcher,
    event::TracedEvent,
    event_index::SharedEventIndex,
    journal::{RepairOutcome, recover, repair_trailing_record},
    metrics::{SpoolMetrics, observe_queue},
    results::ResultsCollector,
    storage::StorageWriter,
    transport::{ConsoleTransport, DeliveryTransport, HttpTransport},
    worker::{DeliveryWorker, WorkerLimits},
};

const WORKER_COUNT: usize = 3;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    match AppMode::from_env()? {
        AppMode::Legacy => run_legacy().await,
        AppMode::Broker => run_broker()
            .await
            .map_err(|error| -> Box<dyn std::error::Error> { error }),
    }
}

async fn run_legacy() -> Result<(), Box<dyn std::error::Error>> {
    tracing::info!("spool starting");

    let meter = global::meter("spool");

    let metrics = Arc::new(SpoolMetrics::new(&meter));

    let config = Config::from_env()?;
    if let Some(routing) = &config.routing {
        tracing::info!(
            destination_count = routing.len(),
            routing_active = false,
            "routing configuration loaded for validation only"
        );
    }

    let shutdown = CancellationToken::new();
    let (sender, receiver) = mpsc::channel::<TracedEvent>(2);

    // Queue gauges count buffered or reserved slots, not active HTTP deliveries.
    let mut queue_gauges = vec![
        observe_queue(
            &meter,
            &sender,
            "spool.queue.used_capacity".to_owned(),
            "Used or reserved queue capacity".to_owned(),
            vec![KeyValue::new("queue", "ingress")],
            |sender| sender.max_capacity().saturating_sub(sender.capacity()),
        ),
        observe_queue(
            &meter,
            &sender,
            "spool.queue.capacity".to_owned(),
            "Maximum queue capacity".to_owned(),
            vec![KeyValue::new("queue", "ingress")],
            |sender| sender.max_capacity(),
        ),
    ];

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
            tracing::info!(
                journal_path = %path.display(),
                backup_path = %backup_path.display(),
                removed_bytes,
                "journal repaired"
            );
        }
    }

    let recovered = recover(path).await?;
    let recovered_retries = Arc::new(recovered.retry_schedules);

    let event_index: SharedEventIndex = Arc::new(sync::Mutex::new(recovered.event_index));

    let (storage_handle, writer_handle) =
        StorageWriter::start_writer(path, Arc::clone(&event_index)).await?;

    let results_collector = ResultsCollector::new(
        results_receiver,
        storage_handle.clone(),
        Arc::clone(&metrics),
    );

    let results_handle = tokio::spawn(results_collector.collect_results());

    for worker_index in 0..WORKER_COUNT {
        let (sender, receiver) = mpsc::channel::<TracedEvent>(1);
        let attributes = vec![
            KeyValue::new("queue", "worker"),
            KeyValue::new("worker_index", worker_index as i64),
        ];
        queue_gauges.push(observe_queue(
            &meter,
            &sender,
            "spool.queue.used_capacity".to_owned(),
            "Used or reserved queue capacity".to_owned(),
            attributes.clone(),
            |sender| sender.max_capacity().saturating_sub(sender.capacity()),
        ));
        queue_gauges.push(observe_queue(
            &meter,
            &sender,
            "spool.queue.capacity".to_owned(),
            "Maximum queue capacity".to_owned(),
            attributes,
            |sender| sender.max_capacity(),
        ));
        worker_senders.push(sender);
        let worker = DeliveryWorker::new(
            receiver,
            results_sender.clone(),
            WorkerLimits::new(1, 4),
            Arc::clone(&transport),
            storage_handle.clone(),
            Arc::clone(&recovered_retries),
            Arc::clone(&metrics),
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
                tracing::info!("shutdown requested; draining accepted events");
                signal_shutdown.cancel();
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to listen for Ctrl+C");
            }
        }
    });

    let server_shutdown = shutdown.clone();

    let serving_result = async move {
        for event in replay_events {
            let context = opentelemetry::Context::new();
            let traced_event = TracedEvent::new(context, event);

            sender
                .send(traced_event)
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
            Arc::clone(&metrics),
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

    tracing::info!(
        forwarded = forwarded_count,
        delivered = summary.delivered(),
        failed = summary.failed(),
        "spool processing summary"
    );

    if shutdown.is_cancelled() {
        tracing::info!("spool stopped gracefully");
    }

    serving_result?;

    drop(queue_gauges);

    Ok(())
}
