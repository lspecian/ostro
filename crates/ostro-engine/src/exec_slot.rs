//! The executor-slot seam: [`ExecSlot`] lets a hot-parked activation give its CPU slot
//! back while it waits, and take it again before guest code continues.
//!
//! # Why
//!
//! The server bounds CPU-side guest execution with `[executor] slots`. An activation used to
//! hold its slot for its whole lease, including the time it was parked hot on an in-flight
//! effect (an HTTP call of several seconds) or a short timer. With 64 slots and a 4 s
//! effect a node then ran at most 16 effect-bound activations per second however idle its
//! CPUs were (durable-bench agent workload, 2026-12).
//!
//! # Contract
//!
//! The sink supplies the slot ([`ActivationSink::exec_slot`](crate::sink::ActivationSink::exec_slot);
//! `None` = the old behaviour: the slot, if any, is held for the whole activation).
//!
//! - **Park.** When an unsatisfied wait parks hot (`host::effects`), after the pre-park
//!   flush committed, the host calls [`ExecSlot::park`] only if the yield is safe for the
//!   instance pool and the memory budget (see below). `true` = the slot was given back and
//!   the activation now holds the implementor's *parked* capacity instead; `false` = it
//!   keeps the slot (no parked capacity left, or no slot held), exactly as before.
//! - **Resume.** Before a resolved wait returns to the guest the host awaits
//!   [`ExecSlot::resume`]; guest code therefore only ever runs while the slot is held. The
//!   whole slot-less time (the park and the wait for a slot) is added to the
//!   activation's wall deadline: `engine.activation_timeout` bounds the time the
//!   activation holds its slot.
//!   A wait that ends in an eviction does not resume: the activation ends, and whoever
//!   runs the next activation of the lease resumes first (the server's executor does so at
//!   the start of every job).
//! - **Window.** A slot-less park that waits only on in-flight effects is not cut at
//!   `engine.hot_wait` (that cut evicted and replayed the run every window, ~15 replays
//!   for a 30 s LLM call): it waits for the effects, ended only by memory pressure (the
//!   parked LRU), cancellation (lease loss), a closed input stream (handoff) or a 10 min
//!   backstop. A park that kept its slot, or that also waits on a timer, keeps the
//!   `hot_wait` window.
//! - **Gate (instances, memory).** A yielding activation keeps its Wasm instance, so
//!   yielding lets more activations be live than there are slots. The host yields only
//!   when (1) the node memory budget is not over its limit and (2) the pool admission
//!   budget still has room for [`ExecSlot::reserve`] more instantiations of this
//!   activation's weight after the yield, so an activation that holds a slot never waits
//!   for an instance held by a yielded one (no slot/instance wait cycle). The
//!   implementor bounds how many activations are yielded at once (its parked capacity).
//!
//! Journaling, effect start/redrive, fencing and fuel are untouched: the park and the
//! resume happen outside guest code, between a committed flush and the delivery of
//! committed inputs.

use std::future::Future;
use std::pin::Pin;

/// A lease's CPU slot as seen by the engine (see the module docs).
pub trait ExecSlot: Send + Sync {
    /// Instantiations the pool must still be able to admit after a yield (the node's slot
    /// count: every slot can then always start an activation).
    fn reserve(&self) -> u32;

    /// Give the slot back while parked; `true` when it was given back.
    fn park(&self) -> bool;

    /// Resolve once the slot is held again (at once when it is held, or when the lease is
    /// gone: a revoked activation is cancelled and never runs guest code again).
    fn resume(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}
