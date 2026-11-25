use std::{path::PathBuf, thread};

use tokio::sync::{mpsc, oneshot};

use crate::broker::message::{EntityName, MessageId, NewMessage, StoredMessage};

use super::{SqliteMessageStore, StoreError};

#[cfg(test)]
mod tests;

const STORE_CHANNEL_CAPACITY: usize = 32;

enum MessageStoreCommand {
    Insert {
        namespace: EntityName,
        message: Box<NewMessage>,
        response: oneshot::Sender<Result<StoredMessage, StoreError>>,
    },
    Get {
        namespace: EntityName,
        id: MessageId,
        response: oneshot::Sender<Result<Option<StoredMessage>, StoreError>>,
    },
}

#[derive(Clone)]
pub(crate) struct MessageStoreHandle {
    sender: mpsc::Sender<MessageStoreCommand>,
}

impl MessageStoreHandle {
    pub(crate) async fn insert_message(
        &self,
        namespace: EntityName,
        message: NewMessage,
    ) -> Result<StoredMessage, StoreError> {
        let (response, result) = oneshot::channel();
        self.sender
            .send(MessageStoreCommand::Insert {
                namespace,
                message: Box::new(message),
                response,
            })
            .await
            .map_err(|_| StoreError::WorkerStopped)?;
        result.await.map_err(|_| StoreError::WorkerStopped)?
    }

    pub(crate) async fn get_message(
        &self,
        namespace: EntityName,
        id: MessageId,
    ) -> Result<Option<StoredMessage>, StoreError> {
        let (response, result) = oneshot::channel();
        self.sender
            .send(MessageStoreCommand::Get {
                namespace,
                id,
                response,
            })
            .await
            .map_err(|_| StoreError::WorkerStopped)?;
        result.await.map_err(|_| StoreError::WorkerStopped)?
    }
}

pub(crate) struct MessageStoreWorker {
    thread: thread::JoinHandle<()>,
}

impl MessageStoreWorker {
    /// Waits for queued commands and connection shutdown after all handles are dropped.
    pub(crate) async fn join(self) -> Result<(), StoreError> {
        tokio::task::spawn_blocking(move || self.thread.join())
            .await
            .map_err(StoreError::Join)?
            .map_err(|_| StoreError::WorkerPanicked)
    }
}

pub(crate) async fn start_message_store(
    path: PathBuf,
) -> Result<(MessageStoreHandle, MessageStoreWorker), StoreError> {
    let (sender, receiver) = mpsc::channel(STORE_CHANNEL_CAPACITY);
    let (ready_tx, ready_rx) = oneshot::channel();

    let thread = thread::Builder::new()
        .name("spool-message-store".to_owned())
        .spawn(move || {
            let store = match SqliteMessageStore::open(&path) {
                Ok(store) => store,
                Err(error) => {
                    let _ = ready_tx.send(Err(error));
                    return;
                }
            };
            if ready_tx.send(Ok(())).is_err() {
                return;
            }

            run_commands(store, receiver);
        })
        .map_err(StoreError::ThreadStart)?;
    let worker = MessageStoreWorker { thread };

    let startup = ready_rx
        .await
        .map_err(|_| StoreError::WorkerStopped)
        .and_then(|result| result);
    match startup {
        Ok(()) => Ok((MessageStoreHandle { sender }, worker)),
        Err(error) => {
            drop(sender);
            worker.join().await?;
            Err(error)
        }
    }
}

fn run_commands(mut store: SqliteMessageStore, mut receiver: mpsc::Receiver<MessageStoreCommand>) {
    while let Some(command) = receiver.blocking_recv() {
        match command {
            MessageStoreCommand::Insert {
                namespace,
                message,
                response,
            } => {
                let _ = response.send(store.insert_message(&namespace, *message));
            }
            MessageStoreCommand::Get {
                namespace,
                id,
                response,
            } => {
                let _ = response.send(store.get_message(&namespace, id));
            }
        }
    }
}
