use std::time::Duration;

use tokio::time::sleep;

#[derive(Debug)]
struct Event {
    id: u64,
    topic: String,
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
async fn main() {
    println!("SPOOL started");
    println!();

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

    let receipts = [
        user_created_receipt,
        invoice_created_receipt,
        payment_received_receipt,
    ];

    let processed_events = receipts.iter().filter(|receipt| receipt.delivered).count();

    println!();
    println!("Processed {} events successfully", processed_events)
}

#[cfg(test)]
mod tests {
    use crate::{DeliveryReceipt, Event, deliver_event};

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
}
