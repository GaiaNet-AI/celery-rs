//! Integration tests against a **real** Redis instance.
//!
//! Enabled by `CELERY_REDIS_TEST_URL` (e.g. `redis://127.0.0.1:6379/0`); without it every
//! test is skipped so `cargo test` stays offline-friendly. Tests share one database but
//! use a distinct queue name each, and clean their own keys up.

use super::claim::QueueHandle;
use super::delivery::RedisDelivery;
use crate::broker::{Broker, BrokerBuilder, Delivery as DeliveryTrait};
use crate::error::BrokerError;
use crate::protocol::{Delivery as ProtocolDelivery, DeliveryInfo, Message};
use async_trait::async_trait;
use deadpool_redis::{Config as PoolConfig, Pool, Runtime};
use std::time::{Duration, Instant};

/// Minimal `Broker` used only so `Delivery::resend` can be called; the Redis
/// implementation ignores it.
pub(super) struct StubBroker;

#[async_trait]
impl Broker for StubBroker {
    fn safe_url(&self) -> String {
        "stub://".into()
    }
    async fn consume(
        &self,
        _queue: &str,
        _error_handler: Box<dyn Fn(BrokerError) + Send + Sync + 'static>,
    ) -> Result<(String, Box<dyn crate::broker::DeliveryStream>), BrokerError> {
        Err(BrokerError::NotConnected)
    }
    async fn cancel(&self, _consumer_tag: &str) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn ack(&self, _delivery: &dyn DeliveryTrait) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn retry(
        &self,
        _delivery: &dyn DeliveryTrait,
        _eta: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn send(&self, _message: &Message, _queue: &str) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn increase_prefetch_count(&self) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn decrease_prefetch_count(&self) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn close(&self) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn reconnect(&self, _connection_timeout: u32) -> Result<(), BrokerError> {
        Ok(())
    }
    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
        self
    }
}

fn test_url() -> Option<String> {
    std::env::var("CELERY_REDIS_TEST_URL").ok()
}

fn pool(url: &str) -> Pool {
    PoolConfig::from_url(url)
        .create_pool(Some(Runtime::Tokio1))
        .expect("pool")
}

fn handle(pool: Pool, queue: &str, visibility_secs: u64) -> QueueHandle {
    QueueHandle::new(pool, queue.into(), DeliveryInfo::for_redis_default())
        .with_visibility_timeout(visibility_secs)
}

/// Task used by the app-level flow test: always fails, capped at one retry.
///
/// Implemented by hand because `#[celery::task]` cannot be used inside the crate
/// itself (see `src/app/tests.rs`).
struct AppFlowAlwaysFails {
    request: crate::task::Request<Self>,
    options: crate::task::TaskOptions,
}

impl AppFlowAlwaysFails {
    fn new() -> crate::task::Signature<Self> {
        crate::task::Signature::<Self>::new(())
    }
}

#[async_trait]
impl crate::task::Task for AppFlowAlwaysFails {
    const NAME: &'static str = "app_flow_always_fails";
    const ARGS: &'static [&'static str] = &[];

    type Params = ();
    type Returns = ();

    fn from_request(
        request: crate::task::Request<Self>,
        options: crate::task::TaskOptions,
    ) -> Self {
        Self { request, options }
    }

    fn request(&self) -> &crate::task::Request<Self> {
        &self.request
    }

    fn options(&self) -> &crate::task::TaskOptions {
        &self.options
    }

    async fn run(&self, _params: Self::Params) -> crate::task::TaskResult<Self::Returns> {
        Err(crate::error::TaskError::UnexpectedError(
            "app flow boom".into(),
        ))
    }
}

async fn push(queue: &QueueHandle, payload: &str) {
    queue
        .send_raw(&queue.queue_name().to_string(), payload.as_bytes())
        .await
        .unwrap();
}

async fn key_count(queue: &QueueHandle) -> (i64, i64, i64) {
    let mut conn = queue.pool.get().await.unwrap();
    let list: i64 = redis::cmd("LLEN")
        .arg(queue.queue_name())
        .query_async(&mut *conn)
        .await
        .unwrap();
    let index: i64 = redis::cmd("ZCARD")
        .arg(queue.unacked_index_key())
        .query_async(&mut *conn)
        .await
        .unwrap();
    let payloads: i64 = redis::cmd("HLEN")
        .arg(queue.unacked_payload_key())
        .query_async(&mut *conn)
        .await
        .unwrap();
    (list, index, payloads)
}

async fn cleanup(queue: &QueueHandle) {
    let mut conn = queue.pool.get().await.unwrap();
    let _: () = redis::cmd("DEL")
        .arg(queue.queue_name())
        .arg(queue.unacked_index_key())
        .arg(queue.unacked_payload_key())
        .arg(queue.legacy_process_map_key())
        .query_async(&mut *conn)
        .await
        .unwrap();
}

fn message(task: &str, retries: Option<u32>) -> String {
    let id = uuid::Uuid::new_v4();
    let payload = match retries {
        Some(r) => format!(
            r#"{{"body":"e30=","content-encoding":"utf-8","content-type":"application/json",
                "headers":{{"id":"{id}","task":"{task}","retries":{r},"timelimit":[null,null]}},
                "properties":{{"correlation_id":"{id}","body_encoding":"base64","delivery_tag":"{id}"}}}}"#
        ),
        None => format!(
            r#"{{"body":"e30=","content-encoding":"utf-8","content-type":"application/json",
                "headers":{{"id":"{id}","task":"{task}","timelimit":[null,null]}},
                "properties":{{"correlation_id":"{id}","body_encoding":"base64","delivery_tag":"{id}"}}}}"#
        ),
    };
    payload.replace('\n', "").replace("  ", " ")
}

/// Claim is atomic: N concurrent claimers take N distinct messages exactly once.
#[tokio::test]
async fn concurrent_claims_are_atomic() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:atomic", 3600);
    cleanup(&queue).await;
    for i in 0..50 {
        push(&queue, &message(&format!("task{i}"), None)).await;
    }

    let mut handles = Vec::new();
    for _ in 0..10 {
        let q = queue.clone();
        handles.push(tokio::spawn(async move {
            let mut ids = Vec::new();
            while let Some((delivery_id, payload)) = q.claim_task().await.unwrap() {
                ids.push((delivery_id, payload));
            }
            ids
        }));
    }
    let mut seen = std::collections::HashSet::new();
    let mut total = 0;
    for h in handles {
        for (delivery_id, _) in h.await.unwrap() {
            assert!(seen.insert(delivery_id), "delivery id handed out twice");
            total += 1;
        }
    }
    assert_eq!(total, 50, "every message must be claimed exactly once");
    let (list, index, payloads) = key_count(&queue).await;
    assert_eq!((list, index, payloads), (0, 50, 50));
    cleanup(&queue).await;
}

/// A late ACK after the sweeper restored the message must not touch anything.
#[tokio::test]
async fn late_ack_after_recovery_is_a_no_op() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:lateack", 1);
    cleanup(&queue).await;
    push(&queue, &message("late", None)).await;

    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    // Force the claim to be expired, then let the sweep restore it.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(queue.recover_expired(10).await.unwrap(), 1);
    let (list, index, _) = key_count(&queue).await;
    assert_eq!(
        (list, index),
        (1, 0),
        "restored to the queue, claim cleared"
    );

    // Late ACK for the *old* delivery id: claim is gone, so nothing may be removed.
    assert!(!queue.release_claim(&delivery_id).await.unwrap());
    let (list_after, _, _) = key_count(&queue).await;
    assert_eq!(list_after, 1, "redelivered copy must survive a late ACK");
    assert_eq!(payload.as_str().len() > 0, true);
    cleanup(&queue).await;
}

/// Early ACK (acks_late = false) followed by a retry must still enqueue the retry.
///
/// The claim is released by the ACK, so a conditional move would see "claim gone" and
/// silently drop the task — this is the regression the review flagged.
#[tokio::test]
async fn early_ack_then_retry_still_enqueues() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:earlyretry", 3600);
    cleanup(&queue).await;
    push(&queue, &message("early", Some(0))).await;

    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    let delivery: ProtocolDelivery = serde_json::from_str(&payload).unwrap();
    let d = RedisDelivery::new(queue.clone(), delivery, delivery_id);

    // App order for acks_late=false: ack first, then retry.
    d.ack().await.unwrap();
    d.resend(&*noop_broker(), None).await.unwrap();

    let (list, index, _) = key_count(&queue).await;
    assert_eq!(index, 0, "claim released by the early ACK");
    assert_eq!(
        list, 1,
        "retry must be enqueued even though the claim was released"
    );
    cleanup(&queue).await;
}

/// A retry from a worker whose claim already expired must NOT enqueue a duplicate.
#[tokio::test]
async fn stale_retry_after_expiry_does_not_duplicate() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:staleretry", 1);
    cleanup(&queue).await;
    push(&queue, &message("stale", Some(0))).await;

    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    let delivery: ProtocolDelivery = serde_json::from_str(&payload).unwrap();
    let d = RedisDelivery::new(queue.clone(), delivery, delivery_id);

    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(queue.recover_expired(10).await.unwrap(), 1);
    // Sweeper already restored the original payload; the stale worker retries now.
    d.resend(&*noop_broker(), None).await.unwrap();

    let (list, index, _) = key_count(&queue).await;
    assert_eq!(list, 1, "exactly one copy, not two");
    assert_eq!(index, 0);
    cleanup(&queue).await;
}

/// Retry bumps the retries header and keeps the original payload shape.
#[tokio::test]
async fn retry_increments_retries_header() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:retries", 3600);
    cleanup(&queue).await;
    push(&queue, &message("bump", Some(2))).await;

    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    let delivery: ProtocolDelivery = serde_json::from_str(&payload).unwrap();
    let d = RedisDelivery::new(queue.clone(), delivery, delivery_id);
    d.resend(&*noop_broker(), None).await.unwrap();

    let mut conn = queue.pool.get().await.unwrap();
    let raw: String = redis::cmd("LINDEX")
        .arg(queue.queue_name())
        .arg(0)
        .query_async(&mut *conn)
        .await
        .unwrap();
    let requeued: ProtocolDelivery = serde_json::from_str(&raw).unwrap();
    assert_eq!(requeued.headers.retries, Some(3));
    cleanup(&queue).await;
}

/// An unparseable message is released instead of lingering in the unacked index.
#[tokio::test]
async fn unparseable_message_is_released() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:garbage", 3600);
    cleanup(&queue).await;
    push(&queue, "this is not json").await;

    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    assert_eq!(payload, "this is not json");
    // This is what the consumer does on a parse failure.
    assert!(queue.release_claim(&delivery_id).await.unwrap());

    let (list, index, payloads) = key_count(&queue).await;
    assert_eq!((list, index, payloads), (0, 0, 0), "claim must not linger");
    cleanup(&queue).await;
}

/// The sweeper fires while the queue is idle, i.e. without any consumer polling.
#[tokio::test]
async fn sweeper_restores_while_idle() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:idle", 1);
    cleanup(&queue).await;
    push(&queue, &message("idle", None)).await;
    let (_delivery_id, _) = queue.claim_task().await.unwrap().expect("claimed");

    // Nothing consumes; only the background sweeper runs. A saturated prefetch count
    // or an empty queue must not stop it, which is why it is its own task.
    let sweeper = super::spawn_sweeper(
        queue.clone(),
        1,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );

    let start = Instant::now();
    let mut restored = false;
    while start.elapsed() < Duration::from_secs(6) {
        if key_count(&queue).await.0 == 1 {
            restored = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    sweeper.abort();
    assert!(
        restored,
        "sweeper must restore expired claims without a consumer"
    );
    cleanup(&queue).await;
}

/// Legacy `_celery.<queue>_process_map` entries are never read, written or expired.
#[tokio::test]
async fn legacy_process_map_is_left_alone() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:legacy", 1);
    cleanup(&queue).await;
    let mut conn = queue.pool.get().await.unwrap();
    let _: () = redis::cmd("HSET")
        .arg(queue.legacy_process_map_key())
        .arg("legacy-corr-id")
        .arg("legacy-payload")
        .query_async(&mut *conn)
        .await
        .unwrap();
    drop(conn);

    push(&queue, &message("new", None)).await;
    let (delivery_id, _) = queue.claim_task().await.unwrap().expect("claimed");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let _ = queue.recover_expired(10).await.unwrap();
    let _ = queue.release_claim(&delivery_id).await;

    let mut conn = queue.pool.get().await.unwrap();
    let legacy: i64 = redis::cmd("HLEN")
        .arg(queue.legacy_process_map_key())
        .query_async(&mut *conn)
        .await
        .unwrap();
    assert_eq!(
        legacy, 1,
        "legacy entries must not be touched by the new path"
    );
    cleanup(&queue).await;
}

/// The prefetch slot is returned at most once even when ack is called twice.
#[tokio::test]
async fn pending_slot_is_taken_once() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:pending", 3600);
    cleanup(&queue).await;
    push(&queue, &message("pending", None)).await;
    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    let delivery: ProtocolDelivery = serde_json::from_str(&payload).unwrap();
    let d = RedisDelivery::new(queue.clone(), delivery, delivery_id);

    assert!(d.take_pending_slot(), "first caller returns the slot");
    assert!(
        !d.take_pending_slot(),
        "second caller must not return it again"
    );
    cleanup(&queue).await;
}

/// A late ACK must not license an unconditional enqueue afterwards.
///
/// This is the regression for `swap(true)`-before-confirming: the ACK finds the claim
/// already recovered, so the following retry must enqueue nothing at all.
#[tokio::test]
async fn late_ack_then_retry_does_not_duplicate() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:lateackretry", 1);
    cleanup(&queue).await;
    push(&queue, &message("late", Some(0))).await;

    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    let delivery: ProtocolDelivery = serde_json::from_str(&payload).unwrap();
    let d = RedisDelivery::new(queue.clone(), delivery, delivery_id);

    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(queue.recover_expired(10).await.unwrap(), 1);

    // App order for acks_late=false on an already-restored claim: ack, then retry.
    d.ack().await.unwrap();
    d.resend(&*noop_broker(), None).await.unwrap();

    let (list, index, _) = key_count(&queue).await;
    assert_eq!(
        list, 1,
        "the restored copy is the only one; no duplicate pushed"
    );
    assert_eq!(index, 0);
    cleanup(&queue).await;
}

/// Two retries in a row enqueue at most one message.
#[tokio::test]
async fn double_retry_enqueues_once() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:doubleretry", 3600);
    cleanup(&queue).await;
    push(&queue, &message("twice", Some(0))).await;

    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    let delivery: ProtocolDelivery = serde_json::from_str(&payload).unwrap();
    let d = RedisDelivery::new(queue.clone(), delivery, delivery_id);

    d.resend(&*noop_broker(), None).await.unwrap();
    d.resend(&*noop_broker(), None).await.unwrap();

    let (list, index, _) = key_count(&queue).await;
    assert_eq!(list, 1, "second retry must be a no-op");
    assert_eq!(index, 0);
    cleanup(&queue).await;
}

/// Early ACK licenses exactly one retry; a second one must not enqueue again.
#[tokio::test]
async fn early_ack_licenses_only_one_retry() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:earlyonce", 3600);
    cleanup(&queue).await;
    push(&queue, &message("once", Some(0))).await;

    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    let delivery: ProtocolDelivery = serde_json::from_str(&payload).unwrap();
    let d = RedisDelivery::new(queue.clone(), delivery, delivery_id);

    d.ack().await.unwrap();
    d.resend(&*noop_broker(), None).await.unwrap();
    d.resend(&*noop_broker(), None).await.unwrap();

    let (list, index, _) = key_count(&queue).await;
    assert_eq!(list, 1, "exactly one retry was enqueued");
    assert_eq!(index, 0);
    cleanup(&queue).await;
}

/// A Redis I/O failure must leave the delivery `Pending`, never `Acknowledged`.
///
/// "Unknown" must not be treated as "early ACK": a later retry has to go through the
/// conditional path instead of an unconditional push.
#[tokio::test]
async fn io_error_is_not_treated_as_early_ack() {
    // Point at a closed port so every command fails.
    let queue = handle(pool("redis://127.0.0.1:1/0"), "acktest:ioerr", 3600);
    let delivery: ProtocolDelivery =
        serde_json::from_str(&message("ioerr", Some(0))).expect("valid message");
    let d = RedisDelivery::new(queue.clone(), delivery, "delivery-io-err".into());

    assert!(
        d.ack().await.is_err(),
        "release must surface the I/O failure"
    );
    assert_eq!(
        d.claim_state().await,
        super::delivery::ClaimState::Pending,
        "unknown outcome must stay Pending"
    );
    assert!(
        d.resend(&*noop_broker(), None).await.is_err(),
        "retry must retry the conditional path, not push blindly"
    );
    assert_eq!(d.claim_state().await, super::delivery::ClaimState::Pending);
}

/// Helper: a broker stand-in for `Delivery::resend`, which ignores the argument.
fn noop_broker() -> Box<dyn Broker> {
    Box::new(StubBroker)
}

/// Two acks in a row are harmless, and the prefetch slot is returned only once.
///
/// This mirrors `RedisBroker::ack`, which calls `take_pending_slot()` before
/// `Delivery::remove()`, so the slot bookkeeping and the claim release stay independent.
#[tokio::test]
async fn double_ack_is_idempotent() {
    let Some(url) = test_url() else { return };
    let queue = handle(pool(&url), "acktest:doubleack", 3600);
    cleanup(&queue).await;
    push(&queue, &message("twice", None)).await;
    let (delivery_id, payload) = queue.claim_task().await.unwrap().expect("claimed");
    let delivery: ProtocolDelivery = serde_json::from_str(&payload).unwrap();
    let d = RedisDelivery::new(queue.clone(), delivery, delivery_id);

    for expected_slot in [true, false] {
        assert_eq!(d.take_pending_slot(), expected_slot);
        d.ack().await.unwrap();
    }
    let (list, index, payloads) = key_count(&queue).await;
    assert_eq!((list, index, payloads), (0, 0, 0));
    cleanup(&queue).await;
}

/// End-to-end through the real `Celery` app: a failing task is retried by the app
/// (`acks_late = false`, so ack-then-retry), and the retry is visible on the queue.
///
/// This exercises `try_handle_delivery`'s ack/retry/ack ordering rather than calling
/// `Delivery` methods directly.
#[tokio::test]
async fn app_flow_retries_after_early_ack() {
    use crate::CeleryBuilder;

    let Some(url) = test_url() else { return };
    let queue_name = "acktest:appflow";

    // Custom setters must run while the concrete type is still visible; the trait
    // setters erase it into `Box<dyn BrokerBuilder>`.
    let broker = Box::new(super::RedisBrokerBuilder::new(&url))
        .visibility_timeout(3600)
        .sweep_interval(1)
        .prefetch_count(2)
        .declare_queue(queue_name);
    let app = CeleryBuilder::new("acktest", &url)
        .broker_builder(broker)
        .default_queue(queue_name)
        .build()
        .await
        .expect("app builds");
    let app = std::sync::Arc::new(app);
    app.register_task::<AppFlowAlwaysFails>()
        .await
        .expect("registered");

    let queue = handle(pool(&url), queue_name, 3600);
    cleanup(&queue).await;

    // Consume with a short timeout: the app settles the delivery, we only inspect Redis.
    let consumer = {
        let app = app.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(Duration::from_secs(6), app.consume()).await;
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;

    app.send_task(AppFlowAlwaysFails::new())
        .await
        .expect("sent");
    tokio::time::sleep(Duration::from_secs(3)).await;

    let (list, index, _) = key_count(&queue).await;
    // The retry has been enqueued (list >= 1) and no claim leaked (index == 0).
    assert!(list >= 1, "the retry must be on the queue, saw {}", list);
    assert_eq!(index, 0, "no in-flight claim may be left behind");

    app.close().await.ok();
    consumer.abort();
    cleanup(&queue).await;
}
