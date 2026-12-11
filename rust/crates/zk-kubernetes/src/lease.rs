use std::time::{Duration, Instant};

use k8s_openapi::{
    api::coordination::v1::{Lease, LeaseSpec},
    apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta},
    jiff::Timestamp,
};
use kube::{Api, api::PostParams};

use crate::{Error, Kubernetes};

pub const LEADER_ELECTION_ID: &str = "zookeeper-operator.zookeeper.operator.io";
pub const LEASE_DURATION: Duration = Duration::from_secs(15);
pub const RENEW_DEADLINE: Duration = Duration::from_secs(10);
pub const RETRY_PERIOD: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
pub enum LeaseOutcome {
    Acquired,
    Renewed,
    HeldByOther,
}

/// A candidate uses local elapsed time since the observed record changed.
/// API writes use the Lease object's resourceVersion as the election CAS.
pub struct LeaseCandidate {
    api: Api<Lease>,
    namespace: String,
    identity: String,
    observed: Option<(Lease, Instant)>,
    last_success: Option<Instant>,
}

impl LeaseCandidate {
    pub fn new(kube: &Kubernetes, namespace: String, identity: String) -> Self {
        Self {
            api: kube.namespaced::<Lease>(&namespace),
            namespace,
            identity,
            observed: None,
            last_success: None,
        }
    }

    pub fn renew_remaining(&self) -> Option<Duration> {
        self.last_success
            .map(|last| RENEW_DEADLINE.saturating_sub(last.elapsed()))
    }

    pub async fn try_acquire_or_renew(&mut self) -> Result<LeaseOutcome, Error> {
        let now = MicroTime(Timestamp::now());
        if let Some((lease, observed_at)) = &self.observed
            && valid(lease, *observed_at)
            && holder(lease) == self.identity
        {
            let mut updated = lease.clone();
            updated.spec = Some(self.record(lease.spec.as_ref(), true, now.clone()));
            if let Ok(persisted) = self
                .api
                .replace(LEADER_ELECTION_ID, &PostParams::default(), &updated)
                .await
            {
                self.observe_success(persisted);
                return Ok(LeaseOutcome::Renewed);
            }
        }

        let Some(mut live) = self.api.get_opt(LEADER_ELECTION_ID).await? else {
            let lease = Lease {
                metadata: ObjectMeta {
                    name: Some(LEADER_ELECTION_ID.into()),
                    namespace: Some(self.namespace.clone()),
                    ..Default::default()
                },
                spec: Some(self.record(None, false, now)),
            };
            self.observe_success(self.api.create(&PostParams::default(), &lease).await?);
            return Ok(LeaseOutcome::Acquired);
        };
        let observed_at = self
            .observed
            .as_ref()
            .filter(|(observed, _)| same_record(observed, &live))
            .map_or_else(Instant::now, |(_, previous)| *previous);
        self.observed = Some((live.clone(), observed_at));
        let own = holder(&live) == self.identity;
        if !own && !holder(&live).is_empty() && valid(&live, observed_at) {
            return Ok(LeaseOutcome::HeldByOther);
        }
        let empty = LeaseSpec::default();
        live.spec = Some(self.record(Some(live.spec.as_ref().unwrap_or(&empty)), own, now));
        let updated = self
            .api
            .replace(LEADER_ELECTION_ID, &PostParams::default(), &live)
            .await?;
        self.observe_success(updated);
        Ok(if own {
            LeaseOutcome::Renewed
        } else {
            LeaseOutcome::Acquired
        })
    }

    fn record(&self, previous: Option<&LeaseSpec>, own: bool, now: MicroTime) -> LeaseSpec {
        let transitions = previous
            .and_then(|spec| spec.lease_transitions)
            .unwrap_or_default();
        LeaseSpec {
            holder_identity: Some(self.identity.clone()),
            lease_duration_seconds: Some(LEASE_DURATION.as_secs() as i32),
            acquire_time: if own {
                previous.and_then(|spec| spec.acquire_time.clone())
            } else {
                Some(now.clone())
            },
            renew_time: Some(now),
            lease_transitions: Some(match (previous, own) {
                (None, _) => 0,
                (Some(_), true) => transitions,
                (Some(_), false) => transitions.wrapping_add(1),
            }),
            ..Default::default()
        }
    }

    fn observe_success(&mut self, lease: Lease) {
        let now = Instant::now();
        self.observed = Some((lease, now));
        self.last_success = Some(now);
    }
}

fn holder(lease: &Lease) -> &str {
    lease
        .spec
        .as_ref()
        .and_then(|spec| spec.holder_identity.as_deref())
        .unwrap_or_default()
}

fn valid(lease: &Lease, observed_at: Instant) -> bool {
    let seconds = lease
        .spec
        .as_ref()
        .and_then(|spec| spec.lease_duration_seconds)
        .unwrap_or_default();
    observed_at.elapsed() < Duration::from_secs(seconds.max(0) as u64)
}

fn same_record(left: &Lease, right: &Lease) -> bool {
    // The Go lock compares LeaderElectionRecord after conversion from LeaseSpec.
    // Its metav1.Time fields are serialized to whole seconds for this comparison.
    fn normalize(lease: &Lease) -> (LeaseSpec, Option<i64>, Option<i64>) {
        let mut spec = lease.spec.clone().unwrap_or_default();
        let acquire = spec.acquire_time.take().map(|value| value.0.as_second());
        let renew = spec.renew_time.take().map(|value| value.0.as_second());
        (spec, acquire, renew)
    }
    normalize(left) == normalize(right)
}
