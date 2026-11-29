//! Opt-in append timing. Checkpoints buffer in memory until the RPC handler
//! releases its service and database guards.
use crate::distribution_native_host::{range_move_trace, range_move_trace_enabled};
use crate::{BicDbError, ClusterNodeId, RangeId, Result};
use std::cell::RefCell;
use std::time::Instant;

struct Timing {
    started: Instant,
    checkpoints: Vec<(&'static str, u128)>,
}

thread_local! {
    static ACTIVE: RefCell<Option<Timing>> = const { RefCell::new(None) };
}

struct Restore(Option<Timing>);
impl Drop for Restore {
    fn drop(&mut self) {
        ACTIVE.with(|active| active.replace(self.0.take()));
    }
}

pub(crate) fn observe<R>(
    caller: &ClusterNodeId,
    rpc_id: u64,
    range: RangeId,
    epoch: u64,
    action: impl FnOnce() -> Result<R>,
) -> Result<R> {
    if !range_move_trace_enabled() {
        return action();
    }
    let started = Instant::now();
    let _restore = Restore(ACTIVE.with(|active| {
        active.replace(Some(Timing {
            started,
            checkpoints: Vec::new(),
        }))
    }));
    range_move_trace(started, || {
        format!("native event append caller={caller} rpc_id={rpc_id} range={range} epoch={epoch} dispatch")
    });
    let result = action();
    checkpoint("result");
    let timing = ACTIVE.with(|active| active.take()).unwrap();
    let outcome = match &result {
        Ok(_) => "ok",
        Err(BicDbError::CommitOutcomeUnknown { .. }) => "commit_outcome_unknown",
        Err(BicDbError::QueryTimedOut) => "query_timeout",
        Err(BicDbError::QueryCanceled) => "query_canceled",
        Err(_) => "refused",
    };
    // Keep separate excerpts short enough for the existing fixture's trace.
    // No event keys, values or transactional payloads leave the handler.
    for checkpoints in timing.checkpoints.chunks(6) {
        range_move_trace(started, || {
            let elapsed = checkpoints
                .iter()
                .map(|(name, ms)| format!("{name}={ms}"))
                .collect::<Vec<_>>()
                .join(" ");
            format!("native event append caller={caller} rpc_id={rpc_id} range={range} epoch={epoch} {outcome} checkpoint_ms {elapsed}")
        });
    }
    result
}

pub(crate) fn checkpoint(phase: &'static str) {
    if range_move_trace_enabled() {
        ACTIVE.with(|active| {
            if let Some(timing) = active.borrow_mut().as_mut() {
                timing
                    .checkpoints
                    .push((phase, timing.started.elapsed().as_millis()));
            }
        });
    }
}
