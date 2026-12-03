//! Native Rust update-admission policies.
//!
//! Policy hooks are synchronous Rust traits: no foreign-language interpreter or source
//! execution is involved. The pipeline is transform, before_update, authorize, then rate.
//! Configured rate buckets are process-local and do not coordinate across replicas.

use crate::{Error, Result, DEFAULT_MAX_BODY_BYTES};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// An allow/deny result returned by authorization and `before_update` hooks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyDecision {
    pub allow: bool,
    pub reason: Option<String>,
}

impl PolicyDecision {
    pub fn allow() -> Self {
        Self {
            allow: true,
            reason: None,
        }
    }

    pub fn deny(reason: impl Into<String>) -> Self {
        Self {
            allow: false,
            reason: Some(reason.into()),
        }
    }
}

/// A policy's rate decision. `bucket` and `cost` are inputs to configured local
/// token buckets; `allow` remains an independent policy veto.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RateDecision {
    pub allow: bool,
    pub bucket: String,
    pub cost: u64,
}

impl RateDecision {
    pub fn allow() -> Self {
        Self {
            allow: true,
            bucket: String::new(),
            cost: 1,
        }
    }

    pub fn in_bucket(bucket: impl Into<String>, cost: u64) -> Self {
        Self {
            allow: true,
            bucket: bucket.into(),
            cost,
        }
    }

    pub fn deny(bucket: impl Into<String>, cost: u64) -> Self {
        Self {
            allow: false,
            bucket: bucket.into(),
            cost,
        }
    }
}

/// A native policy hook set. Implementations may narrow admission or transform
/// JSON updates, but must return an error to fail closed on operational failures.
pub trait Policy: Send + Sync {
    fn authorize(
        &self,
        _principal: &str,
        _capability: &str,
        _update: &[u8],
    ) -> Result<PolicyDecision> {
        Ok(PolicyDecision::allow())
    }

    fn rate(&self, _update: &[u8]) -> Result<RateDecision> {
        Ok(RateDecision::allow())
    }

    fn before_update(&self, _update: &[u8]) -> Result<PolicyDecision> {
        Ok(PolicyDecision::allow())
    }

    /// Return the transformed update bytes. The pipeline validates JSON and
    /// requires the non-negative Telegram `update_id` to remain unchanged.
    fn transform(&self, update: &[u8]) -> Result<Vec<u8>> {
        Ok(update.to_vec())
    }
}

/// The default policy admits updates unless configured otherwise.
pub struct AllowAllPolicy;
impl Policy for AllowAllPolicy {}

#[derive(Clone, Copy)]
struct BucketLimit {
    capacity: u64,
    refill_period: Duration,
}

struct BucketState {
    tokens: f64,
    last_refill: Instant,
}

struct PipelineState {
    policy: Arc<dyn Policy>,
    limits: Mutex<HashMap<String, BucketLimit>>,
    buckets: Mutex<HashMap<String, BucketState>>,
}

/// Ordered update-admission pipeline shared safely between ingress threads.
/// Its optional rate limits are in-memory per-process token buckets, not
/// distributed cluster quotas.
#[derive(Clone)]
pub struct PolicyPipeline {
    state: Arc<PipelineState>,
}

impl Default for PolicyPipeline {
    fn default() -> Self {
        Self::new(Arc::new(AllowAllPolicy))
    }
}

impl PolicyPipeline {
    pub fn new(policy: Arc<dyn Policy>) -> Self {
        Self {
            state: Arc::new(PipelineState {
                policy,
                limits: Mutex::new(HashMap::new()),
                buckets: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Set a process-local token bucket. One full bucket refills over
    /// `refill_period`; capacity and period must both be positive.
    pub fn with_bucket_limit(
        &self,
        bucket: impl Into<String>,
        capacity: u64,
        refill_period: Duration,
    ) -> Result<()> {
        let bucket = bucket.into();
        if bucket.trim().is_empty() || bucket.len() > 128 {
            return Err(Error::Invalid(
                "policy rate bucket must contain 1..=128 bytes".into(),
            ));
        }
        if capacity == 0 || refill_period.is_zero() {
            return Err(Error::Invalid(
                "policy rate bucket capacity and refill period must be positive".into(),
            ));
        }
        self.state
            .limits
            .lock()
            .map_err(|_| Error::Invalid("policy rate limit lock poisoned".into()))?
            .insert(
                bucket,
                BucketLimit {
                    capacity,
                    refill_period,
                },
            );
        Ok(())
    }

    /// Transform and admit one update, using the normal Telegram payload-size cap.
    pub fn admit(&self, update: &[u8]) -> Result<Vec<u8>> {
        self.admit_with_limit(update, DEFAULT_MAX_BODY_BYTES)
    }

    /// Transform and admit one update, constrained by the runtime's body limit.
    pub fn admit_with_limit(&self, update: &[u8], max_bytes: usize) -> Result<Vec<u8>> {
        self.admit_at(update, max_bytes, Instant::now())
    }

    fn admit_at(&self, update: &[u8], max_bytes: usize, now: Instant) -> Result<Vec<u8>> {
        let original = validate_update(update, max_bytes, "incoming")?;
        let transformed = self.state.policy.transform(update)?;
        let transformed_value = validate_update(&transformed, max_bytes, "transformed")?;
        if transformed_value.get("update_id") != original.get("update_id") {
            return Err(Error::Invalid(
                "policy transform changed Telegram update_id".into(),
            ));
        }

        let before = self.state.policy.before_update(&transformed)?;
        if !before.allow {
            return Err(denied("before_update", before.reason.as_deref()));
        }

        let authorization =
            self.state
                .policy
                .authorize("telegram", "telegram.receive", &transformed)?;
        if !authorization.allow {
            return Err(denied("authorization", authorization.reason.as_deref()));
        }

        let rate = self.state.policy.rate(&transformed)?;
        if !rate.allow {
            return Err(Error::Invalid(format!(
                "policy rate denied update{}",
                if rate.bucket.is_empty() {
                    String::new()
                } else {
                    format!(" in bucket {:?}", rate.bucket)
                }
            )));
        }
        self.apply_local_rate(&rate, now)?;
        Ok(transformed)
    }

    fn apply_local_rate(&self, decision: &RateDecision, now: Instant) -> Result<()> {
        if decision.bucket.is_empty() {
            return Ok(());
        }
        if decision.bucket.len() > 128 {
            return Err(Error::Invalid(
                "policy rate bucket exceeds 128 bytes".into(),
            ));
        }
        let limits = self
            .state
            .limits
            .lock()
            .map_err(|_| Error::Invalid("policy rate limit lock poisoned".into()))?;
        let Some(limit) = limits.get(&decision.bucket).copied() else {
            return Ok(());
        };
        let mut buckets = self
            .state
            .buckets
            .lock()
            .map_err(|_| Error::Invalid("policy rate bucket lock poisoned".into()))?;
        let state = buckets
            .entry(decision.bucket.clone())
            .or_insert(BucketState {
                tokens: limit.capacity as f64,
                last_refill: now,
            });
        let elapsed = now
            .saturating_duration_since(state.last_refill)
            .as_secs_f64();
        let refill_rate = limit.capacity as f64 / limit.refill_period.as_secs_f64();
        state.tokens = (state.tokens + elapsed * refill_rate).min(limit.capacity as f64);
        state.last_refill = now;
        if decision.cost as f64 > state.tokens {
            return Err(Error::Invalid(format!(
                "local policy rate limit exceeded for bucket {:?}",
                decision.bucket
            )));
        }
        state.tokens -= decision.cost as f64;
        Ok(())
    }
}

fn validate_update(update: &[u8], max_bytes: usize, stage: &str) -> Result<Value> {
    if update.is_empty() || update.len() > max_bytes {
        return Err(Error::Invalid(format!(
            "{stage} Telegram update size must be 1..={max_bytes} bytes"
        )));
    }
    let value: Value = serde_json::from_slice(update)?;
    let valid_update_id = value
        .as_object()
        .and_then(|object| object.get("update_id"))
        .and_then(Value::as_i64)
        .is_some_and(|id| id >= 0);
    if !valid_update_id {
        return Err(Error::Invalid(format!(
            "{stage} Telegram update has invalid update_id"
        )));
    }
    Ok(value)
}

fn denied(stage: &str, reason: Option<&str>) -> Error {
    Error::Invalid(match reason {
        Some(reason) if !reason.is_empty() => format!("policy {stage} denied update: {reason}"),
        _ => format!("policy {stage} denied update"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    struct OrderedPolicy {
        order: Arc<StdMutex<Vec<&'static str>>>,
    }

    impl Policy for OrderedPolicy {
        fn transform(&self, update: &[u8]) -> Result<Vec<u8>> {
            self.order.lock().unwrap().push("transform");
            let mut value: Value = serde_json::from_slice(update)?;
            value["message"]["text"] = Value::String("normalized".into());
            Ok(serde_json::to_vec(&value)?)
        }

        fn before_update(&self, update: &[u8]) -> Result<PolicyDecision> {
            assert_eq!(
                serde_json::from_slice::<Value>(update)?["message"]["text"],
                "normalized"
            );
            self.order.lock().unwrap().push("before_update");
            Ok(PolicyDecision::allow())
        }

        fn authorize(
            &self,
            principal: &str,
            capability: &str,
            update: &[u8],
        ) -> Result<PolicyDecision> {
            assert_eq!(principal, "telegram");
            assert_eq!(capability, "telegram.receive");
            assert_eq!(
                serde_json::from_slice::<Value>(update)?["message"]["text"],
                "normalized"
            );
            self.order.lock().unwrap().push("authorize");
            Ok(PolicyDecision::allow())
        }

        fn rate(&self, update: &[u8]) -> Result<RateDecision> {
            assert_eq!(
                serde_json::from_slice::<Value>(update)?["message"]["text"],
                "normalized"
            );
            self.order.lock().unwrap().push("rate");
            Ok(RateDecision::in_bucket("updates", 1))
        }
    }

    #[test]
    fn admission_runs_transform_before_update_authorize_then_rate() {
        let order = Arc::new(StdMutex::new(Vec::new()));
        let pipeline = PolicyPipeline::new(Arc::new(OrderedPolicy {
            order: Arc::clone(&order),
        }));
        pipeline
            .with_bucket_limit("updates", 2, Duration::from_secs(60))
            .unwrap();
        let output = pipeline
            .admit(br#"{"update_id":1,"message":{"text":"raw"}}"#)
            .unwrap();
        assert_eq!(
            *order.lock().unwrap(),
            ["transform", "before_update", "authorize", "rate"]
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&output).unwrap()["message"]["text"],
            "normalized"
        );
    }

    struct BucketPolicy;
    impl Policy for BucketPolicy {
        fn rate(&self, _update: &[u8]) -> Result<RateDecision> {
            Ok(RateDecision::in_bucket("shared-local", 2))
        }
    }

    #[test]
    fn local_rate_bucket_charges_cost_refills_and_denies_over_capacity() {
        let pipeline = PolicyPipeline::new(Arc::new(BucketPolicy));
        pipeline
            .with_bucket_limit("shared-local", 4, Duration::from_secs(4))
            .unwrap();
        let start = Instant::now();
        let update = br#"{"update_id":1}"#;
        pipeline
            .admit_at(update, DEFAULT_MAX_BODY_BYTES, start)
            .unwrap();
        pipeline
            .admit_at(update, DEFAULT_MAX_BODY_BYTES, start)
            .unwrap();
        assert!(pipeline
            .admit_at(update, DEFAULT_MAX_BODY_BYTES, start)
            .is_err());
        pipeline
            .admit_at(
                update,
                DEFAULT_MAX_BODY_BYTES,
                start + Duration::from_secs(2),
            )
            .unwrap();
        assert!(pipeline
            .admit_at(
                update,
                DEFAULT_MAX_BODY_BYTES,
                start + Duration::from_secs(2),
            )
            .is_err());
    }

    struct FailClosedPolicy;
    impl Policy for FailClosedPolicy {
        fn before_update(&self, _update: &[u8]) -> Result<PolicyDecision> {
            Err(Error::Invalid("policy backend unavailable".into()))
        }
    }

    #[test]
    fn policy_hook_errors_and_changed_update_ids_fail_closed() {
        let update = br#"{"update_id":4}"#;
        let failed = PolicyPipeline::new(Arc::new(FailClosedPolicy));
        assert!(failed.admit(update).is_err());

        struct RewriteId;
        impl Policy for RewriteId {
            fn transform(&self, _update: &[u8]) -> Result<Vec<u8>> {
                Ok(br#"{"update_id":5}"#.to_vec())
            }
        }
        let changed = PolicyPipeline::new(Arc::new(RewriteId));
        assert!(changed.admit(update).is_err());
    }
}
