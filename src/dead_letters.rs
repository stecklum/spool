use std::{
    collections::BTreeMap,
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
    failed: bool,
}

#[derive(Debug, Default)]
pub(crate) struct DeadLetterIndex {
    entries: BTreeMap<u64, IndexedEvent>,
}

impl DeadLetterIndex {
    pub(crate) fn record_accepted(&mut self, id: u64, topic: String) {
        self.entries.insert(
            id,
            IndexedEvent {
                topic,
                failed: false,
            },
        );
    }

    pub(crate) fn record_failed(&mut self, id: u64) {
        self.entries
            .entry(id)
            .and_modify(|entry| entry.failed = true);
    }

    pub(crate) fn record_delivered(&mut self, id: u64) {
        self.entries.remove(&id);
    }

    pub(crate) fn list_failed(&self) -> Vec<DeadLetter> {
        self.entries
            .iter()
            .filter(|(_, event)| event.failed)
            .map(|(id, event)| DeadLetter {
                id: *id,
                topic: event.topic.clone(),
            })
            .collect()
    }

    pub(crate) fn get_failed(&self, id: u64) -> Option<DeadLetter> {
        self.entries
            .get(&id)
            .filter(|event| event.failed)
            .map(|event| DeadLetter {
                id,
                topic: event.topic.clone(),
            })
    }
}

pub(crate) type SharedDeadLetterIndex = Arc<Mutex<DeadLetterIndex>>;
