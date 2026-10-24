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

    DeliveryReceipt {
        event_id: event.id,
        delivered: true,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    println!("SPOOL started");
    println!();

    let events = [
        Event {
            id: 1,
            topic: String::from("user.created"),
        },
        Event {
            id: 2,
            topic: String::from("invoice.created"),
        },
        Event {
            id: 3,
            topic: String::from("payment.received"),
        },
    ];

    let mut event_deliveries = 0usize;

    for event in events {
        let future = deliver_event(event);

        println!("Future created");

        let receipt = future.await;

        if receipt.delivered {
            event_deliveries += 1;
            println!("Event #{} delivered", receipt.event_id);
        } else {
            println!("Failed to deliver event #{}", receipt.event_id);
        }

        println!();
    }

    println!("Processed {} events successfully", event_deliveries)
}

#[cfg(test)]
mod tests {
    use crate::{Event, deliver_event};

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
}
