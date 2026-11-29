use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::{BicDbError, Result};

/// Host execution admission may be yielded while waiting for another session.
/// The host must reacquire its permit before returning from `resume`.
pub trait BlockingWaitAdmission: std::fmt::Debug + Send + Sync {
    /// Returns true only when this invocation released a permit.
    fn suspend(&self) -> bool;
    fn resume(&self, cancellation: &CancellationToken) -> Result<()>;
}

#[derive(Clone, Debug)]
pub struct CancellationToken {
    cancel_requested: Arc<AtomicBool>,
    upstream_cancel_requests: Arc<[Arc<AtomicBool>]>,
    deadline: Option<Instant>,
    row_lock_timeout: Option<Duration>,
    row_lock_deadline: Option<Instant>,
    wait_admission: Option<Arc<dyn BlockingWaitAdmission>>,
}

impl CancellationToken {
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub fn new(cancel_requested: Arc<AtomicBool>, deadline: Option<Instant>) -> Self {
        Self {
            cancel_requested,
            upstream_cancel_requests: Arc::from([]),
            deadline,
            row_lock_timeout: None,
            row_lock_deadline: None,
            wait_admission: None,
        }
    }

    pub fn uncancelable() -> Self {
        Self {
            cancel_requested: Arc::new(AtomicBool::new(false)),
            upstream_cancel_requests: Arc::from([]),
            deadline: None,
            row_lock_timeout: None,
            row_lock_deadline: None,
            wait_admission: None,
        }
    }

    /// Create an independently cancelable child that also observes every
    /// cancellation source and deadline of its parent.
    ///
    /// Coordinators use this to stop sibling work after a failure without
    /// marking the caller's token as canceled.
    pub fn child(&self) -> Self {
        let mut upstream =
            Vec::with_capacity(self.upstream_cancel_requests.len().saturating_add(1));
        upstream.extend(self.upstream_cancel_requests.iter().cloned());
        upstream.push(Arc::clone(&self.cancel_requested));
        Self {
            cancel_requested: Arc::new(AtomicBool::new(false)),
            upstream_cancel_requests: Arc::from(upstream),
            deadline: self.deadline,
            row_lock_timeout: self.row_lock_timeout,
            row_lock_deadline: self.row_lock_deadline,
            wait_admission: self.wait_admission.clone(),
        }
    }

    /// Create a child with an operation-local deadline. An earlier parent
    /// deadline and all parent cancellation sources still apply. Expiring or
    /// canceling this child does not change its parent or sibling operations.
    pub fn child_with_deadline(&self, deadline: Instant) -> Self {
        let mut child = self.child();
        child.deadline = Some(
            self.deadline
                .map_or(deadline, |parent| parent.min(deadline)),
        );
        child
    }

    /// Independently cancelable child observing both REAL parents and their
    /// earliest deadline. Used only to constrain the new local read phase;
    /// this never extends or cancels either original request.
    pub(crate) fn child_linked_to(&self, other: &Self) -> Self {
        let mut child = self.child();
        let mut upstream = child.upstream_cancel_requests.to_vec();
        upstream.extend(other.upstream_cancel_requests.iter().cloned());
        upstream.push(Arc::clone(&other.cancel_requested));
        child.upstream_cancel_requests = Arc::from(upstream);
        child.deadline = match (child.deadline, other.deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        child
    }

    pub fn cancel(&self) {
        self.cancel_requested.store(true, Ordering::SeqCst);
    }

    /// Set the budget for each blocking row-lock acquisition. Ordinary
    /// statement execution and other wait kinds retain the statement budget.
    pub fn with_row_lock_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.row_lock_timeout = timeout.filter(|timeout| !timeout.is_zero());
        self
    }

    pub(crate) fn start_row_lock_wait(&self) -> Option<Self> {
        let deadline = Instant::now().checked_add(self.row_lock_timeout?)?;
        let mut wait = self.clone();
        wait.row_lock_timeout = None;
        wait.row_lock_deadline = Some(deadline);
        Some(wait)
    }

    fn effective_deadline(&self) -> Option<(Instant, BicDbError)> {
        // PostgreSQL favors the lock deadline given an exact tie.
        if let Some(lock) = self
            .row_lock_deadline
            .filter(|lock| self.deadline.is_none_or(|statement| *lock <= statement))
        {
            return Some((lock, BicDbError::RowLockTimedOut));
        }
        self.deadline
            .map(|deadline| (deadline, BicDbError::QueryTimedOut))
    }

    pub(crate) fn remaining_wait_time(&self) -> Option<Duration> {
        self.effective_deadline()
            .map(|(deadline, _)| deadline.saturating_duration_since(Instant::now()))
    }

    pub fn with_wait_admission(mut self, admission: Arc<dyn BlockingWaitAdmission>) -> Self {
        self.wait_admission = Some(admission);
        self
    }

    /// Release host execution capacity only around an actual blocking wait.
    /// The closure must drop engine/lock-manager latches before it returns:
    /// reacquiring admission while retaining them would invert lock ordering.
    /// Memory reservations, transaction locks and cancellation remain in force.
    pub fn blocking_wait<T>(&self, wait: impl FnOnce() -> T) -> Result<T> {
        self.check()?;
        let suspended = self.wait_admission.as_ref().is_some_and(|a| a.suspend());
        let result = wait();
        if suspended {
            self.wait_admission.as_ref().unwrap().resume(self)?;
        }
        self.check()?;
        Ok(result)
    }

    /// Release host execution capacity when statement execution is finished
    /// but transaction cleanup must still wait for an exclusive catalog lock.
    /// The statement will not resume execution or reacquire admission.
    pub fn release_execution_admission(&self) {
        if let Some(admission) = &self.wait_admission {
            admission.suspend();
        }
    }

    pub fn is_cancel_requested(&self) -> bool {
        self.cancel_requested.load(Ordering::SeqCst)
            || self
                .upstream_cancel_requests
                .iter()
                .any(|request| request.load(Ordering::SeqCst))
    }

    pub fn check(&self) -> Result<()> {
        crate::query_budget::check()?;
        if self.is_cancel_requested() {
            return Err(BicDbError::QueryCanceled);
        }
        if let Some((deadline, error)) = self.effective_deadline() {
            if Instant::now() >= deadline {
                return Err(error);
            }
        }
        Ok(())
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::uncancelable()
    }
}

/// Necessary liveness constraints only. This retains neither wait admission
/// nor any caller-owned resource, exposes no cancel/deadline mutation, and
/// cannot be used as operation or database authority.
pub(crate) struct CancellationLifetime {
    cancel_requested: Arc<AtomicBool>,
    upstream_cancel_requests: Arc<[Arc<AtomicBool>]>,
    deadline: Option<Instant>,
}
impl CancellationToken {
    pub(crate) fn retain_memory_lifetime(&self) -> CancellationLifetime {
        CancellationLifetime {
            cancel_requested: self.cancel_requested.clone(),
            upstream_cancel_requests: self.upstream_cancel_requests.clone(),
            deadline: self.deadline,
        }
    }
}
impl CancellationLifetime {
    pub(crate) fn check(&self) -> Result<()> {
        crate::query_budget::check()?;
        if self.cancel_requested.load(Ordering::SeqCst)
            || self
                .upstream_cancel_requests
                .iter()
                .any(|request| request.load(Ordering::SeqCst))
        {
            return Err(BicDbError::QueryCanceled);
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(BicDbError::QueryTimedOut);
        }
        Ok(())
    }
}

#[cfg(test)]
mod linked_read_phase_tests {
    use super::*;
    #[test]
    fn linked_read_phase_observes_both_original_sources_without_canceling_parents() {
        let first = CancellationToken::uncancelable();
        let second = CancellationToken::uncancelable();
        let child = first.child_linked_to(&second);
        child.cancel();
        assert!(!first.is_cancel_requested());
        assert!(!second.is_cancel_requested());
        let child = first.child_linked_to(&second);
        second.cancel();
        assert!(matches!(child.check(), Err(BicDbError::QueryCanceled)));
        let first = CancellationToken::uncancelable();
        let second = CancellationToken::uncancelable();
        let child = first.child_linked_to(&second);
        first.cancel();
        assert!(matches!(child.check(), Err(BicDbError::QueryCanceled)));
    }
    #[test]
    fn linked_read_phase_preserves_earlier_deadline_and_upstream_cancellation() {
        let expired = Instant::now() - std::time::Duration::from_millis(1);
        let root = CancellationToken::uncancelable();
        let first = root.child();
        let second = CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(expired));
        let child = first.child_linked_to(&second);
        assert_eq!(child.deadline(), Some(expired));
        assert!(matches!(child.check(), Err(BicDbError::QueryTimedOut)));
        let child = first.child_linked_to(&CancellationToken::uncancelable());
        root.cancel();
        assert!(matches!(child.check(), Err(BicDbError::QueryCanceled)));
    }
}

#[cfg(test)]
mod row_lock_deadline_tests {
    use super::*;

    #[test]
    fn an_expired_row_lock_deadline_only_applies_to_its_acquisition() {
        let parent =
            CancellationToken::uncancelable().with_row_lock_timeout(Some(Duration::from_millis(1)));
        let mut first = parent.start_row_lock_wait().unwrap();
        first.row_lock_deadline = Some(Instant::now());
        assert!(matches!(first.check(), Err(BicDbError::RowLockTimedOut)));
        parent.check().unwrap();
        assert!(parent.start_row_lock_wait().unwrap().row_lock_deadline > first.row_lock_deadline);
    }

    #[test]
    fn expired_deadlines_report_the_earlier_timeout_with_lock_timeout_winning_ties() {
        let now = Instant::now();
        let earlier = now - Duration::from_millis(1);
        let mut request = CancellationToken::new(Arc::new(AtomicBool::new(false)), Some(now));
        request.row_lock_deadline = Some(earlier);
        assert!(matches!(request.check(), Err(BicDbError::RowLockTimedOut)));
        request.row_lock_deadline = Some(now);
        assert!(matches!(request.check(), Err(BicDbError::RowLockTimedOut)));
        request.deadline = Some(earlier);
        assert!(matches!(request.check(), Err(BicDbError::QueryTimedOut)));
    }
}
