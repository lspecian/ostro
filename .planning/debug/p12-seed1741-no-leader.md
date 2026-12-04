---
status: awaiting_human_verify
trigger: "cluster_campaign seed 1741 (commit c5ab9a1) failed at fault ~4100: availability: cluster not healthy within 90s after leader kill n2: p0 leader 0 isr [1], p1 leader 3 isr [3], p2 leader 3 isr [3], p3 leader 0 isr [1]"
created: 2026-12-04T15:00:00Z
updated: 2026-12-04T18:30:00Z
---

## Current Focus

hypothesis: CONFIRMED (see Resolution)
test: done (see verification)
expecting: -
next_action: rerun the P12 10k campaign from scratch at the fix commit, alone on dell-4 (not concurrently with P13)

## Symptoms

expected: after leader kill n2 + restart, every partition led with full ISR within 90 s
actual: p0/p3 leader 0 isr [1] (meta committed `elect p0 e1640 l0 [1]` 05:38:20, `elect p3 e1630 l0 [1]` 05:38:18); p1/p2 leader 3 isr [3]; 503 constantly
errors: panic at crates/ostro-repl-conformance/tests/cluster_campaign.rs:123
reproduction: seed 1741, 21 h in, dell-4 ostro-camp12 (concurrent P13 campaign on same NVMe)
started: first seen at fault ~4100/10000

## Eliminated

## Evidence

- timestamp: 2026-12-04T15:05Z
  checked: merged node logs 05:35-05:38:40 (scratch/p12dbg/all.log)
  found: all three nodes log "lost metadata contact" within 0.5 ms of each other, every ~0.6 s after "contact back"; whole-cluster logging gaps of 19.2 s (05:35:24-05:35:43) and 12.3 s (05:36:21-05:36:34), 2-3 s gaps every few s after 05:36:50
  implication: process-wide freezes of all three server processes at once (host / cgroup stall), not per-node bugs

- timestamp: 2026-12-04T15:07Z
  checked: camp12 cgroup on dell-4
  found: memory.events max=856 (limit 36 GiB, runner reported cg_mem 34.8G at 05:34), io.pressure full total=2472 s, some=2891 s
  implication: I/O + memory-limit reclaim stalls in the container

- timestamp: 2026-12-04T15:09Z
  checked: controller lines
  found: n3 meta leader since 05:36:19 (no raft elections after); n3 fresh term p1/p2 requested 05:36:56.77, applied 05:38:00.2 (63 s); n1 fresh-term proposals for p0/p3 from 05:37:00.9 "outcome unknown; retrying" attempts 1-4 at 05:37:24, 05:37:49, 05:38:03, 05:38:21; controller offline elections p3/p0 applied 05:38:18/05:38:20
  implication: each meta commit takes ~60 s; recovery needs at least one more

- timestamp: 2026-12-04T16:00Z
  checked: committed meta log dump of the kept cluster (all 3 nodes, commit 52424)
  found: only 24 entries committed 52401..52424 in ~100 s; 52405-52424 mostly Delete Member(0) read barriers and duplicate ElectLeaders (52349-52366: 18 barriers, 52369-52378: 8 duplicate elects); controller Offline `elect p3 e1630 l0 [1]`/`elect p0 e1640 l0 [1]` decided at 05:37:39.350 (ElectionInfo.elected_at), i.e. on n3's first controller tick after its meta driver resumed from a 15.5 s stall; n3 fresh term p1/p2 ElectLeader decided 05:37:22.9 after barrier, committed 05:38:00
  implication: meta commit latency ~30-40 s; overlapping fresh-term requests stack read barriers

- timestamp: 2026-12-04T16:05Z
  checked: contact flaps 05:37-05:38:40 + raft logs
  found: nodes are mostly OUT of contact: lost 05:37:01.2 -> back 05:37:14.0 (13 s), 05:37:14.9->05:37:23.0, 05:37:23.9->05:37:39.4 (15.5 s), ...; n3 (meta leader, touches contact every driver cycle) loses contact with the rest, so its driver loop was stuck 6-15 s at a time while its tokio runtime kept serving 503s; NO raft election logged after 05:36:19 despite 13 s leader silences (election timeout 0.6-1.2 s), so the followers' drivers were stuck too (shared-disk fsync stall)
  implication: self-demotion fires on each node's own meta-driver stall; every demotion burns the epoch (fresh term) and resets the takeover

- timestamp: 2026-12-04T16:10Z
  checked: dell-4 sar (sa04) + camp12 cgroup
  found: nvme0n1 05:30-05:40 await 150.6 ms avg (17-43 ms before), aqu-sz 152, util 75%, ~40-55 MB/s writes, kbdirty 4.3 GB at 05:40; io.pressure full 2472 s cumulative; P13 campaign running on the same NVMe
  implication: environmental trigger = disk saturation; product amplifies it into a livelock

- timestamp: 2026-12-04T16:12Z
  checked: prior post-mortem 5892ded7 (10k-r2 at 1bb395b, same seed)
  found: identical signature ("metadata Raft leader's driver stalled 5-11 s, all 3 nodes lost and regained contact at the same instants, the leader included"), classified environmental, no fix
  implication: recurring failure class; generalize the p13-offline sole-voter rule

## Resolution

root_cause: Host disk saturation on dell-4 (two campaigns on one NVMe; await 150 ms avg 05:30-05:40) stalled every node's metadata-Raft fsyncs for 6-15 s at a time. The self-demotion watchdog (ostro-server cluster.rs contact_lost) reads leader_contact_age, which only advances while the local meta driver loop runs; so each node's OWN stall (the meta leader n3 included) read as lost metadata contact and demoted every partition it led. Each demotion burns the epoch (fresh term = read barrier + ElectLeader, ~30 s each at that latency) and drops the takeover; ISR re-expansion needs another commit; the next stall (every ~1 s of progress) reset it again: livelock. p0/p3 additionally went offline (leader 0, ISR [1]) because the controller on n3 decided at 05:37:39.35, its first tick after a 15.5 s driver stall, that n1 (silent ~30 s, own stall) was dead; electing n1 back needs another ~30 s commit. Overlapping fresh-term requests (one spawned every term_retry=2 s, none cancelled) stacked read barriers/ElectLeaders onto the stalled group.
fix: (1) raft driver: RaftHandle::cycle_busy_for() (loop lag behind its queue; try_recv-then-recv_timeout, progress published after the cycle handled what it read) + leader contact touched after the cycle + warn on cycles >= 1 s; (2) contact_lost keeps the current demotion state while the local meta loop lag > session_timeout/2 (generalizes p13-offline's sole-voter rule); (3) role driver: single-flight fresh-term request per epoch.
verification: k8s lane p12dbg (dell-2). meta_stall_contact passes with the fix (x4) and FAILS with the old watchdog rule ("p2 on the meta leader (node 3) left leadership ... Offline", lag 687 ms). an_unanswered_term_request_is_not_stacked passes (x4) and FAILS without single-flight (20 requests in 1 s). cycle_busy_for_tracks_a_stuck_cycle and own_meta_loop_stall_keeps_the_current_state pass. fmt, p12-grep-gates, clippy -D warnings (workspace all-targets, and server/meta/partition/cluster with failpoints) clean. Suites: ostro-raft-driver, ostro-meta (+meta_failpoints), ostro-partition (+role_lifecycle failpoints), ostro-cluster, ostro-server lib + single_node_contact + cluster_api, ostro-repl-conformance: 840 passed, 0 failed. Limit: this mitigates the livelock. Meta commits of ~30 s plus the controller's correct offline decision for a node silent for 30 s could still exceed the 90 s bound on a saturated disk.
files_changed: [vendor/ostro-raft-driver/src/driver.rs, crates/ostro-server/src/cluster.rs, crates/ostro-server/tests/meta_stall_contact.rs, crates/ostro-server/Cargo.toml, crates/ostro-partition/src/roles.rs, crates/ostro-partition/tests/role_lifecycle.rs, crates/ostro-partition/tests/common/p12_roles.rs, VENDORED.md]
