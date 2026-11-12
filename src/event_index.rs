use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

use serde::Serialize;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct DeadLetter {
    pub(crate) id: u64,
    pub(crate) topic: String,
}

#[derive(Debug)]
struct IndexedEvent {
    topic: String,
    status: EventStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EventStatus {
    Queued,
    Delivered,
    Failed,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct EventStatusView {
    pub(crate) id: u64,
    pub(crate) topic: String,
    pub(crate) status: EventStatus,
}

#[derive(Debug, Default)]
pub(crate) struct EventIndex {
    entries: BTreeMap<u64, IndexedEvent>,
    idempotency_keys: HashMap<String, u64>,
}

impl EventIndex {
    pub(crate) fn record_accepted(
        &mut self,
        id: u64,
        topic: String,
        idempotency_key: Option<String>,
    ) {
        self.entries.insert(
            id,
            IndexedEvent {
                topic,
                status: EventStatus::Queued,
            },
        );

        if let Some(key) = idempotency_key {
            self.idempotency_keys.insert(key, id);
        }
    }

    pub(crate) fn record_failed(&mut self, id: u64) {
        self.entries
            .entry(id)
            .and_modify(|entry| entry.status = EventStatus::Failed);
    }

    pub(crate) fn record_delivered(&mut self, id: u64) {
        self.entries
            .entry(id)
            .and_modify(|entry| entry.status = EventStatus::Delivered);
    }

    pub(crate) fn list_failed(&self) -> Vec<DeadLetter> {
        self.entries
            .iter()
            .filter(|(_, event)| event.status == EventStatus::Failed)
            .map(|(id, event)| DeadLetter {
                id: *id,
                topic: event.topic.clone(),
            })
            .collect()
    }

    pub(crate) fn get_failed(&self, id: u64) -> Option<DeadLetter> {
        self.entries
            .get(&id)
            .filter(|event| event.status == EventStatus::Failed)
            .map(|event| DeadLetter {
                id,
                topic: event.topic.clone(),
            })
    }

    pub(crate) fn find_key(&self, key: &str) -> Option<(u64, String)> {
        match self.idempotency_keys.get(key) {
            Some(id) => self.entries.get(id).map(|i| (*id, i.topic.clone())),
            None => None,
        }
    }

    pub(crate) fn get_status(&self, id: u64) -> Option<EventStatusView> {
        self.entries
            .get_key_value(&id)
            .map(|(event_id, event)| EventStatusView {
                id: *event_id,
                topic: event.topic.to_owned(),
                status: event.status,
            })
    }
}

pub(crate) type SharedEventIndex = Arc<Mutex<EventIndex>>;
