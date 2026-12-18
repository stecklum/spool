use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use tokio::sync::{Notify, futures::Notified};

use super::{DeliveryTarget, EntityName, PublishTarget};

type Scope = (EntityName, DeliveryTarget);

#[derive(Default)]
struct Group {
    signal: Arc<Notify>,
    listeners: usize,
}

// Keep one signal per actively polled target. No ordering keys or historical
// targets are retained when the last HTTP poll or AMQP link goes away.
#[derive(Default)]
pub(super) struct Waiters(Mutex<HashMap<Scope, Group>>);

pub(in crate::broker) struct Listener<'a> {
    waiters: &'a Waiters,
    scope: Scope,
    signal: Arc<Notify>,
}

impl Waiters {
    pub(super) fn listen(&self, namespace: &EntityName, target: &DeliveryTarget) -> Listener<'_> {
        let scope = (namespace.clone(), target.clone());
        let mut groups = self.0.lock().unwrap();
        let group = groups.entry(scope.clone()).or_default();
        group.listeners += 1;
        Listener {
            waiters: self,
            scope,
            signal: group.signal.clone(),
        }
    }

    pub(super) fn notify_target(&self, namespace: &EntityName, target: DeliveryTarget) {
        let signal = self
            .0
            .lock()
            .unwrap()
            .get(&(namespace.clone(), target))
            .map(|group| group.signal.clone());
        if let Some(signal) = signal {
            signal.notify_waiters();
        }
    }

    pub(super) fn notify_publish(&self, namespace: &EntityName, target: PublishTarget) {
        match target {
            PublishTarget::Queue(queue) => {
                self.notify_target(namespace, DeliveryTarget::Queue(queue));
            }
            PublishTarget::Topic(name) => self.notify_matching(|(ns, target)| {
                ns == namespace && matches!(target, DeliveryTarget::Subscription { topic, .. } if topic == &name)
            }),
        }
    }

    pub(super) fn notify_waiters(&self) {
        self.notify_matching(|_| true);
    }

    fn notify_matching(&self, matches: impl Fn(&Scope) -> bool) {
        let signals: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|(scope, _)| matches(scope))
            .map(|(_, group)| group.signal.clone())
            .collect();
        for signal in signals {
            signal.notify_waiters();
        }
    }
}

impl Listener<'_> {
    // Construct the future before sending the receive command to the actor.
    // An async fn would only register when first polled, after the read.
    pub(in crate::broker) fn notified(&self) -> Notified<'_> {
        self.signal.notified()
    }
}

impl Drop for Listener<'_> {
    fn drop(&mut self) {
        let mut groups = self.waiters.0.lock().unwrap();
        let group = groups
            .get_mut(&self.scope)
            .expect("registered delivery target");
        group.listeners -= 1;
        if group.listeners == 0 {
            groups.remove(&self.scope);
        }
    }
}

#[test]
fn cancelling_the_last_listener_releases_its_target() {
    let waiters = Waiters::default();
    let namespace = "demo".parse().unwrap();
    let queue = DeliveryTarget::Queue("jobs".parse().unwrap());
    let first = waiters.listen(&namespace, &queue);
    let second = waiters.listen(&namespace, &queue);
    drop(first);
    {
        let mut wake = std::pin::pin!(second.notified());
        waiters.notify_target(&namespace, queue);
        assert!(wake.as_mut().enable());
    }
    drop(second);
    assert!(waiters.0.lock().unwrap().is_empty());
}
