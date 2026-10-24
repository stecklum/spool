use std::time::Duration;

use tokio::{sync::mpsc, time::sleep};

#[derive(Debug)]
struct Event {
    id: u64,
    topic: String,
}

impl Event {
    fn new(id: u64, topic: &str) -> Self {
        Self {
            id,
            topic: String::from(topic),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct DeliveryReceipt {
    event_id: u64,
    delivered: bool,
}

struct DeliveryWorker {
    receiver: mpsc::Receiver<Event>,
}

impl DeliveryWorker {
    fn new(receiver: mpsc::Receiver<Event>) -> Self {
        Self { receiver }
    }

    async fn run(mut self) -> Vec<DeliveryReceipt> {
        let mut receipts = Vec::new();
        while let Some(event) = self.receiver.recv().await {
            let receipt = deliver_event(event).await;
            receipts.push(receipt);
        }
        receipts
    }
}

async fn deliver_event(event: Event) -> DeliveryReceipt {
    println!("Delivering event #{} [{}]", event.id, event.topic);

    sleep(Duration::from_millis(300)).await;

    println!("Event #{} delivered", event.id);

    DeliveryReceipt {
        event_id: event.id,
        delivered: true,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("SPOOL started\n");

    let (sender, receiver) = mpsc::channel::<Event>(2);
    let worker = DeliveryWorker::new(receiver);
    let worker_handle = tokio::spawn(async move { worker.run().await });

    let events = vec![
        Event::new(1, "user.created"),
        Event::new(2, "invoice.created"),
        Event::new(3, "payment.received"),
        Event::new(4, "shipment.initiated"),
        Event::new(5, "shipment.completed"),
    ];

    let producer = tokio::spawn(async move {
        for event in events {
            let event_id = event.id;
            sender.send(event).await.expect("receiver should be open");
            println!("Event #{} queued", event_id);
        }
    });

    let receipts = worker_handle.await?;

    producer.await?;

    let processed_events = receipts.iter().filter(|receipt| receipt.delivered).count();

    println!("\nProcessed {processed_events} events successfully");

    Ok(())
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use crate::{DeliveryReceipt, DeliveryWorker, Event, deliver_event};

    #[tokio::test(flavor = "current_thread")]
    async fn receives_all_events_before_channel_closes() {
        let (sender, mut receiver) = mpsc::channel::<Event>(3);
        let events = [
            Event::new(1, "user.created"),
            Event::new(2, "invoice.created"),
            Event::new(3, "payment.received"),
        ];

        for event in events {
            sender.send(event).await.expect("receiver should be open");
        }
        drop(sender);

        let mut received_ids = Vec::new();

        while let Some(event) = receiver.recv().await {
            received_ids.push(event.id);
        }

        assert_eq!(received_ids, vec![1, 2, 3]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bounded_channel_respects_capacity() {
        let (sender, mut receiver) = mpsc::channel::<u64>(1);

        sender.try_send(1).expect("channel should have capacity");

        assert!(matches!(
            sender.try_send(2),
            Err(mpsc::error::TrySendError::Full(2))
        ));

        assert_eq!(receiver.recv().await, Some(1));

        sender.try_send(2).expect("receiving should free capacity");

        assert_eq!(receiver.recv().await, Some(2));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn join_handle_returns_task_result() {
        let handle: tokio::task::JoinHandle<u64> = tokio::spawn(async { 42_u64 });

        let result = handle.await.expect("task should complete successfully");

        assert_eq!(result, 42_u64);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivers_event_successfully() {
        let event_id = 42;

        let event = Event {
            id: event_id,
            topic: String::from("test.started"),
        };

        let receipt = deliver_event(event).await;

        assert_eq!(receipt.event_id, event_id);
        assert!(receipt.delivered);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivers_multiple_events_concurrently() {
        let user_created = Event {
            id: 1,
            topic: String::from("user.created"),
        };

        let invoice_created = Event {
            id: 2,
            topic: String::from("invoice.created"),
        };

        let payment_received = Event {
            id: 3,
            topic: String::from("payment.received"),
        };

        let (user_created_receipt, invoice_created_receipt, payment_received_receipt) = tokio::join!(
            deliver_event(user_created),
            deliver_event(invoice_created),
            deliver_event(payment_received),
        );

        assert_eq!(
            user_created_receipt,
            DeliveryReceipt {
                event_id: 1,
                delivered: true,
            }
        );
        assert_eq!(
            invoice_created_receipt,
            DeliveryReceipt {
                event_id: 2,
                delivered: true,
            }
        );
        assert_eq!(
            payment_received_receipt,
            DeliveryReceipt {
                event_id: 3,
                delivered: true,
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn spawned_tasks_deliver_all_events() {
        let events = vec![
            Event::new(1, "user.created"),
            Event::new(2, "invoice.created"),
            Event::new(3, "payment.received"),
        ];

        let mut handles = Vec::new();

        for event in events {
            let handle = tokio::spawn(deliver_event(event));

            handles.push(handle);
        }

        let mut receipts = Vec::new();

        for handle in handles {
            let receipt = handle.await.unwrap();
            receipts.push(receipt);
        }

        assert_eq!(
            receipts,
            vec![
                DeliveryReceipt {
                    event_id: 1,
                    delivered: true,
                },
                DeliveryReceipt {
                    event_id: 2,
                    delivered: true,
                },
                DeliveryReceipt {
                    event_id: 3,
                    delivered: true,
                },
            ]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivery_worker_processes_all_events() {
        let (sender, receiver) = mpsc::channel::<Event>(3);
        let worker = DeliveryWorker::new(receiver);
        let worker_handle = tokio::spawn(async move { worker.run().await });
        let event_count = 5usize;

        let producer = tokio::spawn(async move {
            for index in 0..event_count as u64 {
                let event = Event::new(index, "test.event");
                sender.send(event).await.expect("receiver should be open");
            }
        });

        let receipts = worker_handle.await.unwrap();

        producer.await.unwrap();

        for index in 0..event_count as u64 {
            assert_eq!(
                receipts[index as usize],
                DeliveryReceipt {
                    event_id: index,
                    delivered: true
                }
            )
        }
    }
}
