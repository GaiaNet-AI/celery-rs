//! Claim bookkeeping: keys, atomic claim, conditional release/move, expiry sweep.
//!
//! Everything here works on per-queue keys derived from the queue name:
//!
//! | key | type | contents |
//! | --- | --- | --- |
//! | `_celery.<queue>` | list | ready messages (kombu-compatible name) |
//! | `_celery.<queue>_unacked_index` | zset | `delivery id -> claim deadline (unix ms)` |
//! | `_celery.<queue>_unacked` | hash | `delivery id -> raw payload` |
//!
//! The legacy `_celery.<queue>_process_map` from older releases is deliberately not
//! read or written; see [`super`] for the migration note.

use super::scripts;

use crate::error::BrokerError;
use crate::protocol::DeliveryInfo;
use deadpool_redis::Pool;
use once_cell::sync::Lazy;
use uuid::Uuid;

pub(super) static CLAIM_S: Lazy<redis::Script> = Lazy::new(|| redis::Script::new(scripts::CLAIM));
pub(super) static ACK_S: Lazy<redis::Script> = Lazy::new(|| redis::Script::new(scripts::ACK));
pub(super) static MOVE_S: Lazy<redis::Script> = Lazy::new(|| redis::Script::new(scripts::MOVE));
pub(super) static RECOVER_S: Lazy<redis::Script> =
    Lazy::new(|| redis::Script::new(scripts::RECOVER));
pub(super) static SERVER_TIME_S: Lazy<redis::Script> =
    Lazy::new(|| redis::Script::new(scripts::SERVER_TIME_MS));

/// Default visibility timeout in seconds; matches kombu's default so a Redis broker
/// shared with Python Celery workers behaves the same way.
pub(super) const DEFAULT_VISIBILITY_TIMEOUT_SECS: u64 = 3600;
/// Default sweeper cadence in seconds; kombu also restores every 10s.
pub(super) const DEFAULT_SWEEP_INTERVAL_SECS: u64 = 10;
/// Upper bound on how many expired claims one sweep pass restores.
pub(super) const RECOVER_BATCH: u32 = 64;

/// A queue plus the connection pool and claim settings needed to talk to Redis.
#[derive(Clone)]
pub struct QueueHandle {
    pub(super) pool: Pool,
    pub(super) queue_name: String,
    pub(super) delivery_info: DeliveryInfo,
    pub(super) visibility_timeout_secs: u64,
}

impl std::fmt::Debug for QueueHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "QueueHandle {{ {} }}", self.queue_name)
    }
}

impl QueueHandle {
    pub fn new(pool: Pool, queue_name: String, delivery_info: DeliveryInfo) -> Self {
        Self {
            pool,
            queue_name,
            delivery_info,
            visibility_timeout_secs: DEFAULT_VISIBILITY_TIMEOUT_SECS,
        }
    }

    pub fn with_visibility_timeout(mut self, secs: u64) -> Self {
        self.visibility_timeout_secs = secs.max(1);
        self
    }

    pub fn queue_name(&self) -> &str {
        &self.queue_name
    }

    /// Legacy in-flight bookkeeping from older releases. Never written by this broker.
    pub fn legacy_process_map_key(&self) -> String {
        format!("_celery.{}_process_map", self.queue_name)
    }

    pub fn unacked_index_key(&self) -> String {
        format!("_celery.{}_unacked_index", self.queue_name)
    }

    pub fn unacked_payload_key(&self) -> String {
        format!("_celery.{}_unacked", self.queue_name)
    }

    pub(super) async fn conn(&self) -> Result<deadpool_redis::Connection, BrokerError> {
        self.pool.get().await.map_err(|e| {
            BrokerError::IoError(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                e,
            ))
        })
    }

    /// Redis server time in unix milliseconds.
    pub(super) async fn server_time_ms(&self) -> Result<i64, BrokerError> {
        let mut conn = self.conn().await?;
        Ok(SERVER_TIME_S.invoke_async(&mut *conn).await?)
    }

    /// Atomically claim one message, returning `(delivery_id, raw payload)`.
    ///
    /// The deadline is computed from Redis `TIME`, not the worker clock.
    pub async fn claim_task(&self) -> Result<Option<(String, String)>, BrokerError> {
        let mut conn = self.conn().await?;
        let now_ms = self.server_time_ms().await?;
        let deadline = now_ms + (self.visibility_timeout_secs as i64).saturating_mul(1000);
        let mut buf = Uuid::encode_buffer();
        let delivery_id = Uuid::new_v4()
            .hyphenated()
            .encode_lower(&mut buf)
            .to_owned();

        let payload: Option<String> = CLAIM_S
            .key(&self.queue_name)
            .key(self.unacked_index_key())
            .key(self.unacked_payload_key())
            .arg(&delivery_id)
            .arg(deadline)
            .invoke_async(&mut *conn)
            .await?;

        Ok(payload.map(|p| (delivery_id, p)))
    }

    /// Release a claim. `Ok(false)` means it was already gone (late or duplicate ACK).
    pub async fn release_claim(&self, delivery_id: &str) -> Result<bool, BrokerError> {
        let mut conn = self.conn().await?;
        let released: i64 = ACK_S
            .key(self.unacked_index_key())
            .key(self.unacked_payload_key())
            .arg(delivery_id)
            .invoke_async(&mut *conn)
            .await?;
        Ok(released == 1)
    }

    /// Conditionally move a claim to `queue`. `Ok(false)` means the claim had expired and
    /// the sweeper already restored it, so nothing was enqueued.
    pub async fn move_claim(
        &self,
        delivery_id: &str,
        payload: &[u8],
        queue: &str,
    ) -> Result<bool, BrokerError> {
        let mut conn = self.conn().await?;
        let moved: i64 = MOVE_S
            .key(self.unacked_index_key())
            .key(self.unacked_payload_key())
            .key(queue)
            .arg(delivery_id)
            .arg(payload)
            .invoke_async(&mut *conn)
            .await?;
        Ok(moved == 1)
    }

    /// Restore at most `limit` expired claims onto this queue.
    pub async fn recover_expired(&self, limit: u32) -> Result<u32, BrokerError> {
        let now_ms = self.server_time_ms().await?;
        let mut conn = self.conn().await?;
        let recovered: u32 = RECOVER_S
            .key(self.unacked_index_key())
            .key(self.unacked_payload_key())
            .key(&self.queue_name)
            .arg(now_ms)
            .arg(limit)
            .invoke_async(&mut *conn)
            .await?;
        Ok(recovered)
    }

    /// Number of legacy in-flight entries, for the one-off migration notice.
    pub async fn legacy_entries(&self) -> Result<i64, BrokerError> {
        let mut conn = self.conn().await?;
        Ok(redis::cmd("HLEN")
            .arg(self.legacy_process_map_key())
            .query_async(&mut *conn)
            .await?)
    }

    pub(super) async fn send_raw(&self, queue: &str, payload: &[u8]) -> Result<(), BrokerError> {
        let mut conn = self.conn().await?;
        redis::cmd("LPUSH")
            .arg(queue)
            .arg(payload)
            .query_async::<()>(&mut *conn)
            .await?;
        Ok(())
    }
}
