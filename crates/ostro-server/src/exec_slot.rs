//! The embedded executor slot of one lease, yieldable while its activation is parked hot
//! (the server half of [`ostro_engine::exec_slot`]).
//!
//! An embedded reservation ([`crate::workers::placement::EmbeddedSlot`]) owns one
//! [`SlotCell`]. The cell is always in exactly one state:
//!
//! | state | holds | meaning |
//! |---|---|---|
//! | `Held` | one `[executor] slots` permit | the lease may run guest code |
//! | `Parked` | one `[executor] max_parked` permit | the activation is parked hot (or was evicted from a park), or its guest code finished and only the terminal commit is left, and it gave its slot back |
//! | `Closed` | nothing | the lease is gone (released, revoked, expired) |
//!
//! So the node's leased embedded activations are at most `slots + max_parked`, and at most
//! `slots` of them run guest code at once.
//!
//! Gauges: [`BUSY_GAUGE`] counts the cells in `Held` (the slots in use) and
//! [`PARKED_GAUGE`] the cells in `Parked`. A lease (a run in status `running`, a tenant's
//! `ostro_tenant_running`, a queue's concurrency) is not a slot: a finishing run gives its
//! slot back before its terminal commit, so the next run can hold that slot while the
//! finished one still shows `running` for one commit round trip.
//!
//! - [`SlotCell::park`] (`Held -> Parked`): only when a parked permit is free right now
//!   (`try_acquire`); the slot permit is returned and the placement's `changed()` bumped,
//!   so a dispatcher may lease a ready run on it.
//! - [`SlotCell::resume`] (`Parked -> Held`): awaits a slot permit. Tokio's semaphore hands a
//!   released permit to queued waiters before any `try_acquire`, so a resuming activation
//!   gets the next free slot ahead of new dispatches (work in progress first). Dropping the
//!   future mid-wait changes nothing. The parked permit is returned once the slot is held.
//! - [`SlotCell::close`] (from the reservation's drop, i.e. with the lease): returns
//!   whatever the cell holds and bumps `changed()`. A `resume` that completes after the
//!   close returns its permit at once: a revoked zombie never re-takes capacity.
//!
//! Fencing is not involved: the attempt token, the lease (renewed by the executor's
//! heartbeat while the activation is parked) and the flow-control permit (tenant /
//! queue concurrency) are owned by the dispatcher's lease exactly as before. A parked
//! activation therefore still counts toward its tenant's `max_concurrency` and its
//! queue's concurrency: those caps count leased (in-progress) activations, slots count CPU.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// Gauge: leased activations without an executor slot (parked hot, or finished and
/// waiting for the terminal commit).
pub const PARKED_GAUGE: &str = "ostro_executor_slots_yielded";

/// Gauge: executor slots held by leases (at most `[executor] slots`).
pub const BUSY_GAUGE: &str = "ostro_executor_slots_busy";

/// The permits are held for their `Drop` (returning them is the point).
#[allow(dead_code)]
enum State {
    Held(OwnedSemaphorePermit),
    Parked(OwnedSemaphorePermit),
    Closed,
}

/// One lease's yieldable slot (see the module docs).
pub struct SlotCell {
    state: Mutex<State>,
    slots: Arc<Semaphore>,
    parked: Arc<Semaphore>,
    /// The node's slot count (the engine's instance headroom per yield).
    reserve: u32,
    changed: Arc<watch::Sender<u64>>,
}

impl std::fmt::Debug for SlotCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let st = match &*self.lock() {
            State::Held(_) => "held",
            State::Parked(_) => "parked",
            State::Closed => "closed",
        };
        f.debug_struct("SlotCell").field("state", &st).finish()
    }
}

fn bump(changed: &watch::Sender<u64>) {
    changed.send_modify(|v| *v = v.wrapping_add(1));
}

impl SlotCell {
    /// A cell holding `permit` (taken from `slots`).
    pub fn new(
        permit: OwnedSemaphorePermit,
        slots: Arc<Semaphore>,
        parked: Arc<Semaphore>,
        reserve: u32,
        changed: Arc<watch::Sender<u64>>,
    ) -> Self {
        metrics::gauge!(BUSY_GAUGE).increment(1.0);
        Self {
            state: Mutex::new(State::Held(permit)),
            slots,
            parked,
            reserve,
            changed,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the cell holds a slot permit right now.
    pub fn is_held(&self) -> bool {
        matches!(&*self.lock(), State::Held(_))
    }

    /// `Held -> Parked` when a parked permit is free; `true` when the slot was returned.
    pub fn park(&self) -> bool {
        let released = {
            let mut st = self.lock();
            if !matches!(&*st, State::Held(_)) {
                return false;
            }
            let Ok(p) = Arc::clone(&self.parked).try_acquire_owned() else {
                return false;
            };
            std::mem::replace(&mut *st, State::Parked(p))
        };
        // Return the slot, then wake the dispatchers (they must find it free).
        drop(released);
        metrics::gauge!(BUSY_GAUGE).decrement(1.0);
        bump(&self.changed);
        metrics::gauge!(PARKED_GAUGE).increment(1.0);
        true
    }

    /// `Parked -> Held`: wait for a slot (at once when held or closed).
    pub async fn resume(&self) {
        if !matches!(&*self.lock(), State::Parked(_)) {
            return;
        }
        let Ok(permit) = Arc::clone(&self.slots).acquire_owned().await else {
            return; // never closed
        };
        let old = {
            let mut st = self.lock();
            match &*st {
                State::Parked(_) => std::mem::replace(&mut *st, State::Held(permit)),
                // Closed meanwhile (the lease is gone), or another resume won: give the
                // permit straight back.
                State::Closed | State::Held(_) => State::Held(permit),
            }
        };
        let was_parked = matches!(old, State::Parked(_));
        drop(old);
        if was_parked {
            metrics::gauge!(BUSY_GAUGE).increment(1.0);
            metrics::gauge!(PARKED_GAUGE).decrement(1.0);
        } else {
            bump(&self.changed);
        }
    }

    /// Return whatever the cell holds (the lease is gone).
    pub fn close(&self) {
        let old = std::mem::replace(&mut *self.lock(), State::Closed);
        match old {
            State::Held(_) => metrics::gauge!(BUSY_GAUGE).decrement(1.0),
            State::Parked(_) => metrics::gauge!(PARKED_GAUGE).decrement(1.0),
            State::Closed => {}
        }
        drop(old);
        bump(&self.changed);
    }
}

impl Drop for SlotCell {
    fn drop(&mut self) {
        // The reservation closes the cell; a cell dropped without that still settles its
        // gauges and permits.
        if !matches!(&*self.lock(), State::Closed) {
            self.close();
        }
    }
}

impl ostro_engine::ExecSlot for SlotCell {
    fn reserve(&self) -> u32 {
        self.reserve
    }

    fn park(&self) -> bool {
        SlotCell::park(self)
    }

    fn resume(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(SlotCell::resume(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn cell(slots: &Arc<Semaphore>, parked: &Arc<Semaphore>) -> SlotCell {
        let p = Arc::clone(slots).try_acquire_owned().expect("slot");
        SlotCell::new(
            p,
            Arc::clone(slots),
            Arc::clone(parked),
            1,
            Arc::new(watch::Sender::new(0)),
        )
    }

    #[tokio::test]
    async fn park_returns_the_slot_and_resume_takes_it_back() {
        let slots = Arc::new(Semaphore::new(1));
        let parked = Arc::new(Semaphore::new(1));
        let c = cell(&slots, &parked);
        assert_eq!(slots.available_permits(), 0);
        assert!(c.park());
        assert_eq!(
            (slots.available_permits(), parked.available_permits()),
            (1, 0)
        );
        assert!(!c.park(), "already parked");
        c.resume().await;
        assert!(c.is_held());
        assert_eq!(
            (slots.available_permits(), parked.available_permits()),
            (0, 1)
        );
        c.resume().await; // no-op when held
        c.close();
        assert_eq!(
            (slots.available_permits(), parked.available_permits()),
            (1, 1)
        );
    }

    #[tokio::test]
    async fn no_parked_capacity_keeps_the_slot() {
        let slots = Arc::new(Semaphore::new(2));
        let parked = Arc::new(Semaphore::new(1));
        let a = cell(&slots, &parked);
        let b = cell(&slots, &parked);
        assert!(a.park());
        assert!(!b.park(), "max_parked reached: b keeps its slot");
        assert!(b.is_held());
        // Leased activations stay within slots + max_parked.
        assert_eq!(
            (slots.available_permits(), parked.available_permits()),
            (1, 0)
        );
    }

    #[tokio::test]
    async fn resume_waits_for_a_slot_and_beats_try_acquire() {
        let slots = Arc::new(Semaphore::new(1));
        let parked = Arc::new(Semaphore::new(1));
        let c = Arc::new(cell(&slots, &parked));
        assert!(c.park());
        // Someone else takes the free slot.
        let other = Arc::clone(&slots).try_acquire_owned().expect("slot");
        let c2 = Arc::clone(&c);
        let t = tokio::spawn(async move { c2.resume().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!t.is_finished(), "no slot free yet");
        drop(other);
        // The queued resume gets the released permit before any try_acquire.
        assert!(Arc::clone(&slots).try_acquire_owned().is_err());
        t.await.expect("resume");
        assert!(c.is_held());
    }

    #[tokio::test]
    async fn close_while_resuming_gives_the_permit_back() {
        let slots = Arc::new(Semaphore::new(1));
        let parked = Arc::new(Semaphore::new(1));
        let c = Arc::new(cell(&slots, &parked));
        assert!(c.park());
        let other = Arc::clone(&slots).try_acquire_owned().expect("slot");
        let c2 = Arc::clone(&c);
        let t = tokio::spawn(async move { c2.resume().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        c.close();
        assert_eq!(
            parked.available_permits(),
            1,
            "close returns the parked permit"
        );
        drop(other);
        t.await.expect("resume");
        assert!(!c.is_held());
        assert_eq!(
            slots.available_permits(),
            1,
            "a closed cell never keeps a slot"
        );
    }
}
