use std::{path::PathBuf, thread};

use tokio::sync::{mpsc, oneshot};

use crate::broker::delivery::{
    DeadLetter, DeliveryId, DeliveryTarget, Lease, LeaseToken, LeasedDelivery,
};
use crate::broker::message::{EntityName, MessageId, NewMessage, StoredMessage};
use crate::broker::publish::PublishOutcome;
use crate::broker::resource::{EntityKey, SubscriptionDefinition};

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
    Publish {
        namespace: EntityName,
        message: Box<NewMessage>,
        response: oneshot::Sender<Result<PublishOutcome, StoreError>>,
    },
    Receive {
        namespace: EntityName,
        target: DeliveryTarget,
        response: oneshot::Sender<Result<Option<LeasedDelivery>, StoreError>>,
    },
    Complete {
        namespace: EntityName,
        delivery_id: DeliveryId,
        token: LeaseToken,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    Renew {
        namespace: EntityName,
        delivery_id: DeliveryId,
        token: LeaseToken,
        response: oneshot::Sender<Result<Lease, StoreError>>,
    },
    Abandon {
        namespace: EntityName,
        delivery_id: DeliveryId,
        token: LeaseToken,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    ListDeadLetters {
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
        response: oneshot::Sender<Result<Vec<DeadLetter>, StoreError>>,
    },
    Get {
        namespace: EntityName,
        id: MessageId,
        response: oneshot::Sender<Result<Option<StoredMessage>, StoreError>>,
    },
    CreateEntity {
        key: EntityKey,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    EntityExists {
        key: EntityKey,
        response: oneshot::Sender<Result<bool, StoreError>>,
    },
    CreateSubscription {
        definition: SubscriptionDefinition,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    ListSubscriptions {
        namespace: EntityName,
        topic: EntityName,
        response: oneshot::Sender<Result<Vec<SubscriptionDefinition>, StoreError>>,
    },
}

#[derive(Clone)]
pub(crate) struct MessageStoreHandle {
    sender: mpsc::Sender<MessageStoreCommand>,
}

impl MessageStoreHandle {
    pub(crate) async fn receive(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
    ) -> Result<Option<LeasedDelivery>, StoreError> {
        self.request(|response| MessageStoreCommand::Receive {
            namespace,
            target,
            response,
        })
        .await
    }

    pub(crate) async fn complete(
        &self,
        namespace: EntityName,
        delivery_id: DeliveryId,
        token: LeaseToken,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::Complete {
            namespace,
            delivery_id,
            token,
            response,
        })
        .await
    }

    pub(crate) async fn renew(
        &self,
        namespace: EntityName,
        delivery_id: DeliveryId,
        token: LeaseToken,
    ) -> Result<Lease, StoreError> {
        self.request(|response| MessageStoreCommand::Renew {
            namespace,
            delivery_id,
            token,
            response,
        })
        .await
    }

    pub(crate) async fn abandon(
        &self,
        namespace: EntityName,
        delivery_id: DeliveryId,
        token: LeaseToken,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::Abandon {
            namespace,
            delivery_id,
            token,
            response,
        })
        .await
    }

    pub(crate) async fn list_dead_letters(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        self.request(|response| MessageStoreCommand::ListDeadLetters {
            namespace,
            target,
            limit,
            response,
        })
        .await
    }

    pub(crate) async fn publish(
        &self,
        namespace: EntityName,
        message: NewMessage,
    ) -> Result<PublishOutcome, StoreError> {
        self.request(|response| MessageStoreCommand::Publish {
            namespace,
            message: Box::new(message),
            response,
        })
        .await
    }

    pub(crate) async fn insert_message(
        &self,
        namespace: EntityName,
        message: NewMessage,
    ) -> Result<StoredMessage, StoreError> {
        self.request(|response| MessageStoreCommand::Insert {
            namespace,
            message: Box::new(message),
            response,
        })
        .await
    }

    pub(crate) async fn get_message(
        &self,
        namespace: EntityName,
        id: MessageId,
    ) -> Result<Option<StoredMessage>, StoreError> {
        self.request(|response| MessageStoreCommand::Get {
            namespace,
            id,
            response,
        })
        .await
    }

    pub(crate) async fn create_entity(&self, key: EntityKey) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::CreateEntity { key, response })
            .await
    }

    pub(crate) async fn entity_exists(&self, key: EntityKey) -> Result<bool, StoreError> {
        self.request(|response| MessageStoreCommand::EntityExists { key, response })
            .await
    }

    pub(crate) async fn create_subscription(
        &self,
        definition: SubscriptionDefinition,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::CreateSubscription {
            definition,
            response,
        })
        .await
    }

    pub(crate) async fn list_subscriptions(
        &self,
        namespace: EntityName,
        topic: EntityName,
    ) -> Result<Vec<SubscriptionDefinition>, StoreError> {
        self.request(|response| MessageStoreCommand::ListSubscriptions {
            namespace,
            topic,
            response,
        })
        .await
    }

    async fn request<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<Result<T, StoreError>>) -> MessageStoreCommand,
    ) -> Result<T, StoreError> {
        let (response, result) = oneshot::channel();
        self.sender
            .send(command(response))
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
            MessageStoreCommand::Publish {
                namespace,
                message,
                response,
            } => {
                let _ = response.send(store.publish(&namespace, *message));
            }
            MessageStoreCommand::Receive {
                namespace,
                target,
                response,
            } => {
                let _ = response.send(store.receive(&namespace, &target));
            }
            MessageStoreCommand::Complete {
                namespace,
                delivery_id,
                token,
                response,
            } => {
                let _ = response.send(store.complete(&namespace, delivery_id, token));
            }
            MessageStoreCommand::Renew {
                namespace,
                delivery_id,
                token,
                response,
            } => {
                let _ = response.send(store.renew(&namespace, delivery_id, token));
            }
            MessageStoreCommand::Abandon {
                namespace,
                delivery_id,
                token,
                response,
            } => {
                let _ = response.send(store.abandon(&namespace, delivery_id, token));
            }
            MessageStoreCommand::ListDeadLetters {
                namespace,
                target,
                limit,
                response,
            } => {
                let _ = response.send(store.list_dead_letters(&namespace, &target, limit));
            }
            MessageStoreCommand::Get {
                namespace,
                id,
                response,
            } => {
                let _ = response.send(store.get_message(&namespace, id));
            }
            MessageStoreCommand::CreateEntity { key, response } => {
                let _ = response.send(store.create_entity(&key));
            }
            MessageStoreCommand::EntityExists { key, response } => {
                let _ = response.send(store.entity_exists(&key));
            }
            MessageStoreCommand::CreateSubscription {
                definition,
                response,
            } => {
                let _ = response.send(store.create_subscription(&definition));
            }
            MessageStoreCommand::ListSubscriptions {
                namespace,
                topic,
                response,
            } => {
                let _ = response.send(store.list_subscriptions(&namespace, &topic));
            }
        }
    }
}
