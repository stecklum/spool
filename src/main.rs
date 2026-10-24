use std::time::Duration;

use tokio::time::sleep;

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
    println!("SPOOL started");
    println!();

    let events = vec![
        Event::new(1, "user.created"),
        Event::new(2, "invoice.created"),
        Event::new(3, "payment.received"),
        Event::new(4, "shipment.initiated"),
        Event::new(5, "shipment.completed"),
    ];

    let mut handles = Vec::new();

    for event in events {
        let handle = tokio::spawn(async move { deliver_event(event).await });
        handles.push(handle);
    }

    let mut receipts = Vec::new();

    for handle in handles {
        let receipt = handle.await?;
        receipts.push(receipt);
    }

    let processed_events = receipts.iter().filter(|receipt| receipt.delivered).count();

    println!("\nProcessed {processed_events} events successfully");

    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::{DeliveryReceipt, Event, deliver_event};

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
}
