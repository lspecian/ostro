# HA commit path: quorum HW and fsync overlap (design note, deferred to 1.x)

Status: **not implemented**. Written with the 2026-12 HA fixes (prompt leader rebalance,
handoff effect drain, 24 partitions, replication metrics). Both changes below touch the
replication safety core and are out of scope for 1.0.

## Evidence

- durable-bench (`/home/lspecian/Development/durable-bench`, Ostro 1.0.0-rc.1, 3 × 2.6 vCPU,
  `values-ha.yaml`): the HA saga at 500 workflows/s shows periodic 3–5 s dips in completions.
  Single-node Ostro is CPU-bound in the same envelope (7.2 of 7.8 CPU,
  `results/_diagnostics-notes.txt`), so the HA pods run at their CPU limit, where cgroup CFS
  throttling stalls whole processes for parts of each 100 ms period. Raw fsync on the SUT volume
  is 0.4 ms typical, up to 3 ms after other tenants' bursts (same file).
- The commit path today (code):
  1. leader `append` → WAL group commit → fsync → `on_durable` (`partition_log.rs`);
  2. each follower's long-poll `Fetch` wakes on the leader's durable end and is served only up
     to it (`read_replica` is capped at the **durable end**, 12-08 W3/B5);
  3. the follower appends, waits for its own fsync, and only then fetches again, reporting the
     new `durable_leo` (`fetcher.rs`, D-P12-23: `fetch_offset == durable_leo` on every request);
  4. the leader's tracker records it and recomputes `HW = min(durable LEO over the maximal
     ISR)` (`hw.rs` `compute_hw`, `replica/watermark.rs` `next_hw`), capped at its own durable
     end; acks and dispatch wait for HW.

  So one commit costs leader fsync + (fetch wake-up + follower append + follower fsync + next
  fetch round trip) of the **slowest** ISR member. Every step on a follower is serial, and the
  HW waits for all ISR members, not a quorum. A follower that stalls for less than
  `replica_lag_max` (10 s default) is never shrunk out of the ISR, so its stall becomes a
  commit stall on every partition it follows. A 3–5 s throttling or fsync stall on one node
  matches the dips.
- Until 2026-12 the metrics could not tell a slow follower from leader-side CPU throttling:
  only `ostro_isr_size` (then a constant 1), `ostro_wal_log_*` and `ostro_route_forward_seconds`
  existed. The HA fixes add `ostro_replication_commit_seconds` and
  `ostro_replication_local_durable_seconds` (leader), `ostro_replica_fetch_seconds` and
  `ostro_replica_follower_fsync_seconds` (follower), `ostro_isr_changes_total` and the
  leaders-per-node gauges (docs/metrics.md). **Re-run the HA saga with them before choosing
  either option**: `commit` rising while `local_durable` stays flat, with one node's
  `follower_fsync` or `fetch_seconds{outcome="data"}` spiking at the same time, confirms the
  follower hypothesis; `local_durable` rising on the leader points at the leader (CPU or disk),
  where neither option helps much.

## Option 1: HW over a quorum instead of the whole ISR

`HW = the min_insync-th largest durable LEO among the maximal ISR` (Raft-style commit), so one
slow ISR member no longer holds the HW.

Risks:

- **Election safety changes.** Today every ISR member holds every committed record, so the
  controller may elect *any* live ISR member (controller.rs `Plan::Elect`, handoff to any ISR
  target). With a quorum HW, an ISR member can lack committed records: electing it loses
  acknowledged writes. Election would have to pick the member with the largest durable LEO
  among a quorum that it can prove is complete (Raft voting, or KIP-966 eligible leader
  replicas with a last-known-ELR rule), which is a new protocol, not a parameter.
- ISR shrink/expand (12-04 two-phase rule), the handoff catch-up target, `min_insync` checks,
  the snapshot-install and divergence rules and the read lease all assume "ISR = has everything
  below HW". Each needs re-proof.
- The replication conformance scenarios, the Jepsen checker and the mutant matrix encode the
  current rule (e.g. the `hw_leader_leo` and `ignore_min_insync` mutants). Their oracles must not
  be weakened, so the change needs new scenarios that bite on the new failure modes first.
- Behaviour visible to operators changes: with RF=3 / min_insync=2 the cluster would ack with
  one follower arbitrarily behind; losing the leader and the up-to-date follower together then
  loses acked data that the all-ISR rule would have kept (it would have refused to ack).

## Option 2: fsync overlap (serve beyond the leader's durable end)

Let `read_replica` serve up to the leader's log end instead of its durable end, so followers
fetch, append and fsync while the leader's own fsync is still running. HW stays
`min(durable LEO over the ISR)` (still capped at the leader's own durable end), so nothing is
acknowledged earlier than it is durable everywhere; the gain is overlapping the leader fsync
with the follower round instead of running them in series.

Risks:

- Followers can hold a suffix the leader never made durable. If the leader crashes before its
  fsync, it restarts with a shorter log while a follower (possibly the next leader) has records
  the old leader lost. That is safe only if those records are never treated as committed and
  truncation always follows the new leader (KIP-101/279 epoch rules). The 12-08 cap (W3/B5) was
  chosen so that a follower's log is always a prefix of something durable on the leader; lifting
  it re-opens the divergence cases the cap closed (same epoch, same base, different bytes after
  a leader restart that re-appends before a new term is elected).
- The B5 "caught-up target" (`leader_durable_end` sampled before the read) feeds ISR expansion;
  serving beyond it changes what "caught up" means and needs a new invariant.
- Blob references (F11): a follower may fetch a blob for a record the leader then loses; GC of
  such orphans needs a rule.
- Smaller expected gain than option 1 (it removes one leader fsync, sub-ms to 3 ms here, from
  each round, not a stalled follower), so it does not address the 3–5 s dips if the follower
  hypothesis holds.

## Recommendation

Keep both for 1.x. First measure with the new metrics. If a slow follower is confirmed, the
cheaper levers come before either option: give the HA pods CPU headroom (no CFS throttling at
the steady load), consider a shorter `replica_lag_max` (a stalled follower is shrunk sooner;
cost: more ISR churn), and size `fetch_max_wait`. Option 1 is the real fix for tail latency
under one slow replica, and needs a full protocol change with new conformance scenarios and a
campaign; option 2 is a smaller latency gain with its own divergence risks.
