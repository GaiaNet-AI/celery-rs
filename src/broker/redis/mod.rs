//! Redis broker: builder, consumer stream, sweeper, and the `Broker` impl.
//!
//! # Recovery in mixed Rust and Python deployments
//!
//! Rust and Kombu consumers can receive compatible messages from the same ready queue.
//! Once claimed, a delivery belongs to the claiming transport's recovery mechanism.
//! Rust consumers scan a per-queue index of deadlines fixed at claim time. Kombu Redis
//! consumers scan their own unacked index of receipt times using the scanner's timeout.
//! This lets a Rust queue retain its visibility window when another queue uses a shorter
//! timeout. Sharing recovery would require a common record format, expiry policy and
//! routing rules for restoring deliveries across both transports.
//!
//! Keep a patched Rust consumer for each affected queue until its Rust claims have
//! completed or been restored to the ready queue. Apply the same drain procedure to
//! Kombu claims before retiring the last Python recovery consumer.
//!
//! See [`claim`] for the key layout and [`delivery`] for the terminal-state rules.

pub(super) mod claim;
pub(super) mod delivery;
pub(super) mod scripts;

pub use delivery::RedisDelivery;

use super::{Broker, BrokerBuilder, Delivery, DeliveryError, DeliveryStream};
use crate::error::BrokerError;
use crate::protocol::{Delivery as ProtocolDelivery, DeliveryInfo, Message};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use claim::{
    QueueHandle, DEFAULT_SWEEP_INTERVAL_SECS, DEFAULT_VISIBILITY_TIMEOUT_SECS, RECOVER_BATCH,
};
use deadpool_redis::{Config as PoolConfig, Pool, Runtime};
use futures::{Future, Stream};
use log::{debug, error, info, warn};
use std::clone::Clone;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::Arc;
use std::task::{Poll, Waker};
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::task::JoinHandle;
use uuid::Uuid;

#[cfg(test)]
use std::any::Any;

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v: &u64| *v > 0)
        .unwrap_or(default)
}

struct Config {
    broker_url: String,
    prefetch_count: u16,
    queues: HashSet<String>,
    heartbeat: Option<u16>,
    visibility_timeout_secs: u64,
    sweep_interval_secs: u64,
}

pub struct RedisBrokerBuilder {
    config: Config,
}

impl RedisBrokerBuilder {
    /// How long a claimed message stays invisible before the sweeper restores it.
    ///
    /// Defaults to `CELERY_REDIS_VISIBILITY_TIMEOUT` (seconds), else 3600.
    pub fn visibility_timeout(mut self: Box<Self>, secs: u64) -> Box<Self> {
        self.config.visibility_timeout_secs = secs.max(1);
        self
    }

    /// How often the sweeper scans for expired claims.
    ///
    /// Defaults to `CELERY_REDIS_UNACKED_SWEEP_INTERVAL` (seconds), else 10.
    pub fn sweep_interval(mut self: Box<Self>, secs: u64) -> Box<Self> {
        self.config.sweep_interval_secs = secs.max(1);
        self
    }
}

#[async_trait]
impl BrokerBuilder for RedisBrokerBuilder {
    fn new(broker_url: &str) -> Self {
        RedisBrokerBuilder {
            config: Config {
                broker_url: broker_url.into(),
                prefetch_count: 10,
                queues: HashSet::new(),
                heartbeat: Some(60),
                visibility_timeout_secs: env_u64(
                    "CELERY_REDIS_VISIBILITY_TIMEOUT",
                    DEFAULT_VISIBILITY_TIMEOUT_SECS,
                ),
                sweep_interval_secs: env_u64(
                    "CELERY_REDIS_UNACKED_SWEEP_INTERVAL",
                    DEFAULT_SWEEP_INTERVAL_SECS,
                ),
            },
        }
    }

    fn prefetch_count(mut self: Box<Self>, prefetch_count: u16) -> Box<dyn BrokerBuilder> {
        self.config.prefetch_count = prefetch_count;
        self
    }

    fn declare_queue(mut self: Box<Self>, name: &str) -> Box<dyn BrokerBuilder> {
        self.config.queues.insert(name.into());
        self
    }

    fn heartbeat(mut self: Box<Self>, heartbeat: Option<u16>) -> Box<dyn BrokerBuilder> {
        if heartbeat.is_some() {
            warn!("Setting heartbeat on redis broker has no effect on anything");
        }
        self.config.heartbeat = heartbeat;
        self
    }

    async fn build(&self, _connection_timeout: u32) -> Result<Box<dyn Broker>, BrokerError> {
        debug!(
            "Creating deadpool-redis pool for queues {:?}",
            self.config.queues
        );
        let pool_config = PoolConfig::from_url(&self.config.broker_url);
        let pool = pool_config
            .create_pool(Some(Runtime::Tokio1))
            .map_err(|e| BrokerError::InvalidBrokerUrl(format!("Pool creation failed: {}", e)))?;

        let (tx, rx) = channel(1);
        info!(
            "Redis broker ready (visibility_timeout={}s, sweep_interval={}s)",
            self.config.visibility_timeout_secs, self.config.sweep_interval_secs
        );
        Ok(Box::new(RedisBroker {
            uri: self.config.broker_url.clone(),
            pool,
            prefetch_count: Arc::new(AtomicU16::new(self.config.prefetch_count)),
            pending_tasks: Arc::new(AtomicU16::new(0)),
            waker_rx: tokio::sync::Mutex::new(rx),
            waker_tx: tx,
            is_closed: Arc::new(AtomicBool::new(false)),
            delivery_info: DeliveryInfo::for_redis_default(),
            visibility_timeout_secs: self.config.visibility_timeout_secs,
            sweep_interval_secs: self.config.sweep_interval_secs,
        }))
    }
}

pub struct RedisBroker {
    uri: String,
    pool: Pool,

    prefetch_count: Arc<AtomicU16>,
    pending_tasks: Arc<AtomicU16>,
    waker_rx: tokio::sync::Mutex<Receiver<Waker>>,
    /// Kept so a future multi-consumer hand-off can wake peers; the ack path already
    /// wakes the local stream through `waker_rx`.
    #[allow(dead_code)]
    waker_tx: Sender<Waker>,
    is_closed: Arc<AtomicBool>,

    delivery_info: DeliveryInfo,
    visibility_timeout_secs: u64,
    sweep_interval_secs: u64,
}

type ConsumerOutput = Result<RedisDelivery, BrokerError>;
type ConsumerOutputFuture = Box<dyn Future<Output = ConsumerOutput> + Send>;

pub struct Consumer {
    queue: QueueHandle,
    error_handler: Box<dyn Fn(BrokerError) + Send + Sync + 'static>,
    polled_pop: Option<std::pin::Pin<ConsumerOutputFuture>>,
    pending_tasks: Arc<AtomicU16>,
    prefetch_count: Arc<AtomicU16>,
    sweeper: Option<JoinHandle<()>>,
}

impl Drop for Consumer {
    fn drop(&mut self) {
        if let Some(handle) = self.sweeper.take() {
            handle.abort();
        }
    }
}

impl DeliveryStream for Consumer {}

impl Stream for Consumer {
    type Item = Result<Box<dyn Delivery>, Box<dyn DeliveryError>>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<std::option::Option<<Self as futures::Stream>::Item>> {
        if self.pending_tasks.load(Ordering::SeqCst) >= self.prefetch_count.load(Ordering::SeqCst)
            && self.prefetch_count.load(Ordering::SeqCst) > 0
        {
            debug!("Pending tasks limit reached");
            return Poll::Pending;
        }
        let mut polled_pop = if self.polled_pop.is_none() {
            // Clone the handle rather than borrowing `self`: the stored future must stay
            // `Send`, and `Consumer` itself is not `Sync`.
            Box::pin(fetch_next(self.queue.clone()))
        } else {
            self.polled_pop.take().unwrap()
        };
        if let Poll::Ready(item) = Future::poll(polled_pop.as_mut(), cx) {
            match item {
                Ok(item) => {
                    self.pending_tasks.fetch_add(1, Ordering::SeqCst);
                    Poll::Ready(Some(Ok(Box::new(item))))
                }
                Err(err) => {
                    (self.error_handler)(err);
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        } else {
            self.polled_pop = Some(polled_pop);
            Poll::Pending
        }
    }
}

/// Claim the next message for `queue`, skipping empty polls with a short sleep.
async fn fetch_next(queue: QueueHandle) -> ConsumerOutput {
    loop {
        match queue.claim_task().await? {
            None => tokio::time::sleep(tokio::time::Duration::from_millis(1000)).await,
            Some((delivery_id, payload)) => {
                let delivery: ProtocolDelivery = match serde_json::from_str(&payload[..]) {
                    Ok(delivery) => delivery,
                    Err(err) => {
                        // The claim already owns the payload; an unparseable message
                        // must not linger in the unacked index forever.
                        let _ = queue.release_claim(&delivery_id).await;
                        return Err(err.into());
                    }
                };
                debug!(
                    "Claimed delivery_id={} tag={} task={}",
                    delivery_id, delivery.properties.delivery_tag, delivery.headers.task
                );
                return Ok(RedisDelivery::new(queue, delivery, delivery_id));
            }
        }
    }
}

/// Spawn the sweeper for one queue.
///
/// Deliberately independent of the delivery stream: an empty queue and a saturated
/// prefetch count must both still restore expired claims on schedule.
fn spawn_sweeper(
    queue: QueueHandle,
    interval_secs: u64,
    is_closed: Arc<AtomicBool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker =
            tokio::time::interval(tokio::time::Duration::from_secs(interval_secs.max(1)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // first tick fires immediately; skip it
        loop {
            ticker.tick().await;
            if is_closed.load(Ordering::SeqCst) {
                debug!("Sweeper stopping: broker closed");
                return;
            }
            match queue.recover_expired(RECOVER_BATCH).await {
                Ok(0) => {}
                Ok(n) => warn!(
                    "Restored {} expired delivery/deliveries to queue {}",
                    n,
                    queue.queue_name()
                ),
                Err(err) => error!(
                    "Failed to restore expired deliveries on queue {}: {}",
                    queue.queue_name(),
                    err
                ),
            }
        }
    })
}

#[async_trait]
impl Broker for RedisBroker {
    async fn consume(
        &self,
        queue: &str,
        error_handler: Box<dyn Fn(BrokerError) + Send + Sync + 'static>,
    ) -> Result<(String, Box<dyn DeliveryStream>), BrokerError> {
        let handle = QueueHandle::new(
            self.pool.clone(),
            queue.to_string(),
            self.delivery_info.clone(),
        )
        .with_visibility_timeout(self.visibility_timeout_secs);

        // One-off migration notice: legacy entries carry no deadline, so they are left
        // alone rather than guessed at.
        match handle.legacy_entries().await {
            Ok(n) if n > 0 => warn!(
                "Queue {} has {} legacy in-flight entr(y/ies) in {}; they carry no deadline and \
                 will not be auto-restored. Drain them manually once the workers that wrote them \
                 are gone.",
                queue,
                n,
                handle.legacy_process_map_key()
            ),
            Ok(_) => {}
            Err(err) => debug!("Could not inspect legacy process map: {}", err),
        }

        let sweeper = spawn_sweeper(
            handle.clone(),
            self.sweep_interval_secs,
            Arc::clone(&self.is_closed),
        );
        info!(
            "Sweeper started for queue {} (visibility_timeout={}s, interval={}s)",
            queue, self.visibility_timeout_secs, self.sweep_interval_secs
        );

        let consumer = Consumer {
            queue: handle,
            error_handler,
            polled_pop: None,
            prefetch_count: Arc::clone(&self.prefetch_count),
            pending_tasks: Arc::clone(&self.pending_tasks),
            sweeper: Some(sweeper),
        };

        let mut buffer = Uuid::encode_buffer();
        let uuid = Uuid::new_v4().hyphenated().encode_lower(&mut buffer);
        Ok((uuid.to_owned(), Box::new(consumer)))
    }

    async fn cancel(&self, _consumer_tag: &str) -> Result<(), BrokerError> {
        Ok(())
    }

    async fn ack(&self, delivery: &dyn Delivery) -> Result<(), BrokerError> {
        // Return the prefetch slot exactly once per delivery, including the
        // early-ack + retry + ack sequence the app can produce.
        if delivery.take_pending_slot() {
            self.pending_tasks.fetch_sub(1, Ordering::SeqCst);
        }
        delivery.remove().await?;
        let mut waker_rx = self.waker_rx.lock().await;
        let dummy_waker = futures::task::noop_waker_ref();
        let mut dummy_ctx = std::task::Context::from_waker(dummy_waker);
        if let Poll::Ready(Some(waker)) = waker_rx.poll_recv(&mut dummy_ctx) {
            waker.wake();
        }
        Ok(())
    }

    async fn retry(
        &self,
        delivery: &dyn Delivery,
        eta: Option<DateTime<Utc>>,
    ) -> Result<(), BrokerError> {
        // `resend` distinguishes early-ack (enqueue unconditionally) from a claim we
        // still own (atomic move) from an expired claim (do nothing).
        delivery.resend(self, eta).await
    }

    async fn send(&self, message: &Message, queue: &str) -> Result<(), BrokerError> {
        if self.is_closed.load(Ordering::SeqCst) {
            return Err(BrokerError::NotConnected);
        }
        let handle = QueueHandle::new(
            self.pool.clone(),
            queue.to_string(),
            self.delivery_info.clone(),
        );
        handle
            .send_raw(
                queue,
                &message.json_serialized(Some(self.delivery_info.clone()))?,
            )
            .await
    }

    async fn increase_prefetch_count(&self) -> Result<(), BrokerError> {
        self.prefetch_count.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn decrease_prefetch_count(&self) -> Result<(), BrokerError> {
        self.prefetch_count.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }

    async fn close(&self) -> Result<(), BrokerError> {
        self.is_closed.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn safe_url(&self) -> String {
        match redis::parse_redis_url(&self.uri[..]) {
            Some(url) => format!(
                "{}://{}:***@{}:{}/{}",
                url.scheme(),
                url.username(),
                url.host_str().unwrap(),
                url.port().unwrap(),
                url.path(),
            ),
            None => {
                error!("Invalid redis url.");
                String::new()
            }
        }
    }

    async fn reconnect(&self, _connection_timeout: u32) -> Result<(), BrokerError> {
        let mut conn = self.pool.get().await.map_err(|e| {
            BrokerError::IoError(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                e,
            ))
        })?;
        let _: String = redis::cmd("PING").query_async(&mut *conn).await?;
        self.is_closed.store(false, Ordering::SeqCst);
        Ok(())
    }

    #[cfg(test)]
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod unit {
    use super::*;

    fn handle(queue: &str) -> QueueHandle {
        QueueHandle::new(
            PoolConfig::from_url("redis://127.0.0.1:1/0")
                .create_pool(Some(Runtime::Tokio1))
                .expect("pool config"),
            queue.into(),
            DeliveryInfo::for_redis_default(),
        )
    }

    #[test]
    fn unacked_keys_are_per_queue_and_separate_from_legacy() {
        let h = handle("example_queue");
        assert_eq!(h.unacked_index_key(), "_celery.example_queue_unacked_index");
        assert_eq!(h.unacked_payload_key(), "_celery.example_queue_unacked");
        assert_eq!(h.legacy_process_map_key(), "_celery.example_queue_process_map");
        assert_ne!(h.unacked_index_key(), h.legacy_process_map_key());
        assert_ne!(h.unacked_payload_key(), h.legacy_process_map_key());
    }

    #[test]
    fn visibility_timeout_is_never_zero() {
        assert_eq!(
            handle("q")
                .with_visibility_timeout(0)
                .visibility_timeout_secs,
            1
        );
    }

    #[test]
    fn scripts_guard_on_claim_ownership() {
        // ACK must never enqueue, MOVE must only enqueue when it won the ZREM, and
        // neither may touch the legacy map.
        assert!(!scripts::ACK.contains("LPUSH"));
        assert!(scripts::MOVE.contains("if redis.call('ZREM'"));
        assert!(scripts::MOVE.contains("return 1"));
        assert!(scripts::CLAIM.contains("RPOP"));
        assert!(scripts::RECOVER.contains("ZRANGEBYSCORE"));
        assert!(scripts::SERVER_TIME_MS.contains("TIME"));
        for s in [
            scripts::CLAIM,
            scripts::ACK,
            scripts::MOVE,
            scripts::RECOVER,
            scripts::SERVER_TIME_MS,
        ] {
            assert!(
                !s.contains("_process_map"),
                "legacy key must not be touched"
            );
        }
    }
}
