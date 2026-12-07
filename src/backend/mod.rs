use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fmt;

use crate::error::{BackendError, TaskError};
use crate::task::ResultValue;

mod redis;
pub use redis::RedisBackend;

/// Task states that mirror the canonical Celery state machine.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum TaskState {
    Pending,
    Started,
    Retry,
    Success,
    Failure,
}

impl TaskState {
    pub fn is_ready(self) -> bool {
        matches!(self, TaskState::Success | TaskState::Failure)
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let as_str = match self {
            TaskState::Pending => "PENDING",
            TaskState::Started => "STARTED",
            TaskState::Retry => "RETRY",
            TaskState::Success => "SUCCESS",
            TaskState::Failure => "FAILURE",
        };
        write!(f, "{}", as_str)
    }
}

/// Metadata persisted in a result backend.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskMeta {
    pub task_id: String,
    pub status: TaskState,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default)]
    pub traceback: Option<String>,
    #[serde(default)]
    pub children: Vec<Value>,
    #[serde(default)]
    pub date_done: Option<DateTime<Utc>>,
    #[serde(default)]
    pub retries: Option<u32>,
    #[serde(default)]
    pub eta: Option<DateTime<Utc>>,
    #[serde(default)]
    pub meta: Option<Value>,
}

impl TaskMeta {
    pub fn pending(task_id: &str) -> Self {
        Self {
            task_id: task_id.into(),
            status: TaskState::Pending,
            result: None,
            traceback: None,
            children: Vec::new(),
            date_done: None,
            retries: None,
            eta: None,
            meta: None,
        }
    }

    pub fn started(task_id: &str) -> Self {
        Self {
            task_id: task_id.into(),
            status: TaskState::Started,
            result: None,
            traceback: None,
            children: Vec::new(),
            date_done: None,
            retries: None,
            eta: None,
            meta: None,
        }
    }

    pub fn success<R>(task_id: &str, result: &R) -> Result<Self, serde_json::Error>
    where
        R: ResultValue,
    {
        Ok(Self {
            task_id: task_id.into(),
            status: TaskState::Success,
            result: Some(result.to_json_value()?),
            traceback: None,
            children: Vec::new(),
            date_done: Some(Utc::now()),
            retries: None,
            eta: None,
            meta: None,
        })
    }

    pub fn failure(task_id: &str, error: &TaskError) -> Self {
        let (exc_type, exc_message) = match error {
            TaskError::ExpectedError(msg) => ("ExpectedError", msg.clone()),
            TaskError::UnexpectedError(msg) => ("UnexpectedError", msg.clone()),
            TaskError::TimeoutError => ("TimeoutError", "task timed out".into()),
            TaskError::Retry(_) => ("Retry", "task retry requested".into()),
        };

        // Celery keeps the exception itself under `result`: Python's
        // `BaseBackend.exception_to_python` (called by `meta_from_decoded` for
        // every EXCEPTION_STATE) expects a mapping with `exc_type` and
        // `exc_message`, otherwise it tries `dict("<a string>")` and raises
        // `ValueError: dictionary update sequence element #0 has length 1`.
        //
        // `exc_module` is intentionally omitted: the Rust error variants have no
        // Python counterpart, so Python falls back to
        // `create_exception_cls(exc_type, celery.exceptions.__name__)`.
        // `meta` stays `None` to keep the payload Celery-compatible.
        Self {
            task_id: task_id.into(),
            status: TaskState::Failure,
            result: Some(json!({
                "exc_type": exc_type,
                "exc_message": exc_message,
            })),
            traceback: None,
            children: Vec::new(),
            date_done: Some(Utc::now()),
            retries: None,
            eta: None,
            meta: None,
        }
    }

    pub fn retry(
        task_id: &str,
        error: &TaskError,
        eta: Option<DateTime<Utc>>,
        retries: u32,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            status: TaskState::Retry,
            result: Some(Value::String(error.to_string())),
            traceback: None,
            children: Vec::new(),
            date_done: Some(Utc::now()),
            retries: Some(retries),
            eta,
            meta: None,
        }
    }
}

#[async_trait]
pub trait ResultBackend: Send + Sync {
    async fn store_task_meta(&self, meta: TaskMeta) -> Result<(), BackendError>;
    async fn get_task_meta(&self, task_id: &str) -> Result<Option<TaskMeta>, BackendError>;
    async fn forget(&self, task_id: &str) -> Result<(), BackendError>;
}

/// Best-effort human-readable failure message.
///
/// Understands both the Celery-compatible shape written by this crate
/// (exception dict under `result`) and metadata written by older celery-rs
/// releases (plain string `result` plus `meta.exc_message`), so results that
/// are already in Redis stay readable after the shape change.
pub(crate) fn failure_message(meta: &TaskMeta) -> Option<String> {
    if let Some(msg) = meta
        .result
        .as_ref()
        .and_then(|value| value.get("exc_message"))
        .and_then(Value::as_str)
    {
        return Some(msg.to_string());
    }
    if let Some(msg) = meta
        .meta
        .as_ref()
        .and_then(|meta| meta.get("exc_message"))
        .and_then(Value::as_str)
    {
        return Some(msg.to_string());
    }
    meta.result
        .as_ref()
        .and_then(Value::as_str)
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::TaskError;

    #[test]
    fn success_meta_contains_result() {
        let meta = TaskMeta::success("abc", &42u32).unwrap();
        assert_eq!(meta.status, TaskState::Success);
        assert_eq!(meta.task_id, "abc");
        assert_eq!(meta.result, Some(Value::from(42u32)));
        assert!(meta.date_done.is_some());
    }

    #[test]
    fn failure_meta_encodes_celery_exception_dict() {
        let err = TaskError::ExpectedError("boom".into());
        let meta = TaskMeta::failure("xyz", &err);
        assert_eq!(meta.status, TaskState::Failure);
        assert_eq!(
            meta.result,
            Some(json!({
                "exc_type": "ExpectedError",
                "exc_message": "boom",
            }))
        );
        assert_eq!(meta.meta, None);
    }

    /// The exact shape Python's `BaseBackend.exception_to_python` consumes:
    /// `result` is a mapping with a string `exc_type` and an `exc_message`.
    #[test]
    fn failure_meta_matches_python_exception_contract() {
        for (err, expected_type, expected_message) in [
            (
                TaskError::ExpectedError("expected boom".into()),
                "ExpectedError",
                "expected boom",
            ),
            (
                TaskError::UnexpectedError("unexpected boom".into()),
                "UnexpectedError",
                "unexpected boom",
            ),
            (TaskError::TimeoutError, "TimeoutError", "task timed out"),
        ] {
            let meta = TaskMeta::failure("abc", &err);
            let result = meta.result.expect("failure meta must carry a result");
            let obj = result
                .as_object()
                .expect("celery requires `result` to be a mapping");
            assert_eq!(
                obj.get("exc_type").and_then(Value::as_str),
                Some(expected_type)
            );
            assert_eq!(
                obj.get("exc_message").and_then(Value::as_str),
                Some(expected_message)
            );
            // Only present when the error maps to a real Python module; Rust
            // error variants have none and Python falls back gracefully.
            assert!(obj.get("exc_module").is_none());
        }
    }

    /// Reading must keep working for both the new Celery dict and metadata
    /// written by older celery-rs releases (plain string + `meta`).
    #[test]
    fn failure_message_reads_both_shapes() {
        let err = TaskError::UnexpectedError("bounded boom".into());
        let new_meta = TaskMeta::failure("t1", &err);
        assert_eq!(failure_message(&new_meta).as_deref(), Some("bounded boom"));

        let legacy = TaskMeta {
            task_id: "t2".into(),
            status: TaskState::Failure,
            result: Some(Value::String(
                "task raised unexpected error: old boom".into(),
            )),
            traceback: None,
            children: Vec::new(),
            date_done: None,
            retries: None,
            eta: None,
            meta: Some(json!({
                "exc_type": "UnexpectedError",
                "exc_message": "old boom",
            })),
        };
        assert_eq!(failure_message(&legacy).as_deref(), Some("old boom"));
    }
}
