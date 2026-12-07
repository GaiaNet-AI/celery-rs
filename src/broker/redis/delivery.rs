//! The delivery handle the app sees, and the exactly-once bookkeeping behind it.
//!
//! A delivery ends in exactly one terminal way, and the distinction decides whether a
//! later retry may enqueue anything:
//!
//! | state | meaning | a later `resend` |
//! | --- | --- | --- |
//! | `Pending` | still owns the claim, nothing settled | conditional move (atomic) |
//! | `Acknowledged` | we released the claim **ourselves** (early ACK) | enqueue once |
//! | `Finalized` | moved by a retry, or claim was already gone | enqueue nothing |
//!
//! `Acknowledged` is only entered after Redis confirmed we owned the claim. A late ACK
//! that finds `!owned` (the sweeper already restored the message) goes to `Finalized`
//! instead — otherwise a following retry would push a duplicate onto the queue. Redis
//! I/O errors leave the state untouched, so "unknown" is never mistaken for "early ACK".
//!
//! The prefetch slot is separate: it is returned at most once per delivery via
//! `take_pending_slot`, because the app may ack, retry and ack again.

use super::claim::QueueHandle;
use crate::broker::{Broker, Delivery};
use crate::error::{BrokerError, ProtocolError};
use crate::protocol::{Delivery as ProtocolDelivery, Message, TryDeserializeMessage};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use log::warn;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Mutex;

/// Where this delivery's claim stands. See the module docs for the transition table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClaimState {
    Pending,
    Acknowledged,
    Finalized,
}

/// One claimed message plus its bookkeeping.
pub struct RedisDelivery {
    pub(super) queue: QueueHandle,
    pub(super) delivery: ProtocolDelivery,
    pub(super) delivery_id: String,
    state: Mutex<ClaimState>,
    pending_decremented: AtomicBool,
}

impl fmt::Debug for RedisDelivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisDelivery")
            .field("queue", &self.queue.queue_name())
            .field("delivery_id", &self.delivery_id)
            .field("task", &self.delivery.headers.task)
            .finish()
    }
}

impl RedisDelivery {
    pub(super) fn new(queue: QueueHandle, delivery: ProtocolDelivery, delivery_id: String) -> Self {
        Self {
            queue,
            delivery,
            delivery_id,
            state: Mutex::new(ClaimState::Pending),
            pending_decremented: AtomicBool::new(false),
        }
    }

    /// Current state, for assertions in regression tests.
    #[cfg(test)]
    pub(super) async fn claim_state(&self) -> ClaimState {
        *self.state.lock().await
    }

    /// Release the claim, transitioning to a terminal state only on a definite answer.
    async fn release(&self) -> Result<(), BrokerError> {
        let mut state = self.state.lock().await;
        match *state {
            // Duplicate ACK or ACK after a retry already settled the claim.
            ClaimState::Acknowledged | ClaimState::Finalized => return Ok(()),
            ClaimState::Pending => {}
        }

        match self.queue.release_claim(&self.delivery_id).await {
            Ok(true) => {
                // We owned it: an early ACK. A following retry may enqueue once.
                *state = ClaimState::Acknowledged;
                Ok(())
            }
            Ok(false) => {
                // Already recovered by the sweeper; the redelivered copy has its own id.
                // Nothing may be enqueued from this delivery any more.
                warn!(
                    "Late ACK for delivery {} on queue {}: claim already recovered, ignored",
                    self.delivery_id,
                    self.queue.queue_name()
                );
                *state = ClaimState::Finalized;
                Ok(())
            }
            Err(err) => {
                // Unknown is not "acked": keep `Pending` so a retry still goes through
                // the conditional move instead of an unconditional push.
                warn!(
                    "Could not release claim {} on queue {}: {}",
                    self.delivery_id,
                    self.queue.queue_name(),
                    err
                );
                Err(err)
            }
        }
    }

    /// Re-enqueue with `retries + 1`, at most once, only when that is safe.
    async fn requeue(&self) -> Result<(), BrokerError> {
        let mut state = self.state.lock().await;
        match *state {
            // Only a *successful* early ACK licenses exactly one unconditional enqueue.
            ClaimState::Acknowledged => {
                let payload = self.retried_payload()?;
                // Flip before the await: a concurrent second caller must not enqueue too.
                *state = ClaimState::Finalized;
                let queue_name = self.queue.queue_name().to_owned();
                self.queue.send_raw(&queue_name, &payload).await?;
                return Ok(());
            }
            // Retry already happened, or the claim expired and the sweeper restored the
            // original payload. Enqueueing again would duplicate the task.
            ClaimState::Finalized => {
                warn!(
                    "Retry for delivery {} on queue {} ignored: delivery already settled",
                    self.delivery_id,
                    self.queue.queue_name()
                );
                return Ok(());
            }
            ClaimState::Pending => {}
        }

        let payload = self.retried_payload()?;
        match self
            .queue
            .move_claim(&self.delivery_id, &payload, self.queue.queue_name())
            .await
        {
            Ok(true) => {
                *state = ClaimState::Finalized;
                Ok(())
            }
            Ok(false) => {
                // Claim expired and the sweeper already put the original payload back.
                warn!(
                    "Stale retry for delivery {} on queue {}: claim expired and was already \
                     restored, retry not enqueued",
                    self.delivery_id,
                    self.queue.queue_name()
                );
                *state = ClaimState::Finalized;
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Serialize the message with `retries + 1`.
    fn retried_payload(&self) -> Result<Vec<u8>, BrokerError> {
        let mut message = self.delivery.clone().try_deserialize_message()?;
        let retries = message.headers.retries.unwrap_or_default();
        message.headers.retries = Some(retries.saturating_add(1));
        Ok(message.json_serialized(Some(self.queue.delivery_info.clone()))?)
    }
}

#[async_trait]
impl Delivery for RedisDelivery {
    async fn resend(
        &self,
        _broker: &dyn Broker,
        _eta: Option<DateTime<Utc>>,
    ) -> Result<(), BrokerError> {
        self.requeue().await
    }

    async fn remove(&self) -> Result<(), BrokerError> {
        self.release().await
    }

    async fn ack(&self) -> Result<(), BrokerError> {
        self.release().await
    }

    /// Called by the broker once per delivery; returns `true` when the prefetch slot
    /// still needs to be returned. Late/duplicate acks return `false`.
    fn take_pending_slot(&self) -> bool {
        !self.pending_decremented.swap(true, Ordering::SeqCst)
    }
}

impl TryDeserializeMessage for RedisDelivery {
    fn try_deserialize_message(&self) -> Result<Message, ProtocolError> {
        self.delivery.try_deserialize_message()
    }
}
