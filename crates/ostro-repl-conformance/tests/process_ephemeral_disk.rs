//! 15-08 (V2-14(a), roadmap criterion 4, tier C): an ephemeral-disk node loses its whole data
//! directory and rejoins its 3-node cluster by itself, with no acknowledged run lost.
//! `#[ignore]`:
//!
//! ```text
//! cargo build -p ostro --features failpoints --target-dir target/failpoints --locked
//! cargo test --release -p ostro-repl-conformance --features failpoints --locked \
//!   --test process_ephemeral_disk -- --ignored --test-threads=1 --nocapture
//! ```
//!
//! (`OSTRO_FAILPOINT_BIN=<target dir>/debug/ostro` when the binary lives elsewhere; `SKIP:`
//! is printed when it is missing.)
//!
//! Setup (every test, its own cluster): one `ostro server` (the seed, node 1) under the
//! continuous cross-partition workload (`process_p13::Load`), `cluster init`, two `ostro
//! cluster join`s -> RF 3 / ISR 3 / min_insync 2. A joiner is then made an ephemeral-disk
//! node (`[node] disk = ephemeral` + `[cluster.auto_join]` at the seed), killed with SIGKILL,
//! its data directory deleted and restarted with the same config: it auto-joins under a NEW
//! node id (the seed replaces the dead member advertising the same cluster address, which
//! becomes a Removed tombstone) while the load keeps running.
//!
//! Variants: `wipe_follower_only_node` (the joiner leading the fewest partitions, plus the
//! negative control: a join with the live member's cluster address is refused `member_alive`
//! and the membership is unchanged), `wipe_leader_of_partitions` (the joiner leading the most
//! partitions, with the ISR-only election audit), `double_wipe_same_address` (two wipes of
//! the same address: two tombstones, one live member). Checks after every wipe: the new id
//! differs; the old id is `removed`; RF 3 / full ISR without the old id; the load keeps
//! getting runs acknowledged; at the end the Phase 12/13 final checks and the outcomes oracle
//! over every run acknowledged before, during and after (none lost, each terminal exactly
//! once). The oracles are the unchanged `process_p13` ones.
//!
//! The wiped node is never the seed (later joins and the auto-join go through it).
//! Report: `$OSTRO_P13_REPORT_DIR/process_ephemeral_disk/<variant>/report.txt`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use ostro_repl_conformance::harness::p13::{NodeOpts, P13Harness};
use ostro_repl_conformance::harness::process::ProcCluster;
use ostro_repl_conformance::harness::process::ProcOptions;
use ostro_repl_conformance::harness::{ClusterHarness, ClusterSpec};
use ostro_repl_conformance::scenarios::process::skip_reason;
use ostro_repl_conformance::scenarios::process::tools::{live, published_all, wait_meta_leader};
use ostro_repl_conformance::scenarios::process_p13::{
    HEAL_T, Load, ScenarioFailure, WORKLOAD_GUESTS, deploy_guests, final_checks, host_line,
    outcomes, post, status, wait_healthy, write_report,
};
use serde_json::{Value, json};
use tokio::time::Instant;

const TEST: &str = "process_ephemeral_disk";
const SEED: u64 = 1;
const RF_T: Duration = Duration::from_secs(120);
const RUN_T: Duration = Duration::from_secs(120);
const TOMBSTONE_T: Duration = Duration::from_secs(60);

fn f(oracle: &'static str, detail: impl Into<String>) -> ScenarioFailure {
    ScenarioFailure {
        oracle,
        detail: detail.into(),
    }
}

fn hf(
    what: &'static str,
) -> impl Fn(ostro_repl_conformance::harness::HarnessError) -> ScenarioFailure {
    move |e| f("harness", format!("{what}: {e}"))
}

/// Every partition at RF 3 / full ISR, a leader, and none of `gone` among the replicas.
async fn wait_rf3(c: &ProcCluster, gone: &[u64]) -> Result<Duration, ScenarioFailure> {
    let t0 = Instant::now(); // clock-exempt: measurement
    let mut last = String::new();
    while t0.elapsed() < RF_T {
        let parts = published_all(c);
        if parts.iter().all(|a| {
            a.replicas.len() == 3
                && a.isr.len() == 3
                && a.leader != 0
                && !a.replicas.iter().any(|r| gone.contains(r))
        }) {
            return Ok(t0.elapsed());
        }
        last = format!(
            "{:?}",
            parts
                .iter()
                .map(|a| (a.partition, a.leader, a.replicas.clone(), a.isr.clone()))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(f(
        "availability",
        format!("RF 3 / full ISR not reached within {RF_T:?}: {last}"),
    ))
}

fn state_of(st: &Value, id: u64) -> Option<String> {
    st["members"]
        .as_array()?
        .iter()
        .find(|m| m["node_id"].as_u64() == Some(id))
        .and_then(|m| m["state"].as_str().map(str::to_owned))
}

/// `(node id, state)` of every member, for the unchanged-membership comparison.
fn members(st: &Value) -> BTreeMap<u64, String> {
    st["members"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| Some((m["node_id"].as_u64()?, m["state"].as_str()?.to_owned())))
        .collect()
}

/// Poll the seed's status until `old` is `removed`.
async fn wait_removed(c: &ProcCluster, old: u64) -> Result<Duration, ScenarioFailure> {
    let t0 = Instant::now(); // clock-exempt: measurement
    while t0.elapsed() < TOMBSTONE_T {
        if let Some(st) = status(c, SEED).await
            && state_of(&st, old).as_deref() == Some("removed")
        {
            return Ok(t0.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Err(f(
        "membership",
        format!("old member {old} is not a Removed tombstone within {TOMBSTONE_T:?}"),
    ))
}

/// Joiner leading the fewest (`most = false`) or most partitions (ties: lowest id).
fn pick(c: &ProcCluster, joiners: &[u64], most: bool) -> u64 {
    let mut count: BTreeMap<u64, usize> = joiners.iter().map(|j| (*j, 0)).collect();
    for a in published_all(c) {
        if let Some(n) = count.get_mut(&a.leader) {
            *n += 1;
        }
    }
    let it = count.iter().map(|(n, k)| (*k, *n));
    let best = if most {
        it.max_by_key(|(k, n)| (*k, std::cmp::Reverse(*n)))
    } else {
        it.min_by_key(|(k, n)| (*k, *n))
    };
    best.map_or(joiners[0], |(_, n)| n)
}

struct Setup {
    c: ProcCluster,
    joined: Vec<u64>,
    load: Load,
}

async fn setup(seed: u64, out: &mut String) -> Result<Setup, ScenarioFailure> {
    let spec = ClusterSpec {
        seed,
        ..ClusterSpec::single()
    };
    let mut c = ProcCluster::start_single_with(spec, ProcOptions::default(), None)
        .await
        .map_err(hf("start the seed node"))?;
    wait_meta_leader(&c).await?;
    deploy_guests(&c, &WORKLOAD_GUESTS).await?;
    c.cluster_init(SEED).await.map_err(hf("cluster init"))?;
    let mut joined = Vec::new();
    for _ in 0..2 {
        let id = c
            .add_node(NodeOpts {
                level_max: None,
                advertise: true,
            })
            .await
            .map_err(hf("cluster join"))?;
        joined.push(id);
    }
    wait_rf3(&c, &[]).await?;
    wait_healthy(&c, &[], HEAL_T, "setup").await?;
    let load = Load::start(&c, &[], false);
    load.wait_acked(200, Duration::from_secs(300)).await?;
    let _ = writeln!(
        out,
        "setup: seed 1 + joiners {joined:?}, RF 3; {} runs acknowledged before the first wipe",
        load.acked()
    );
    Ok(Setup { c, joined, load })
}

/// One wipe of `victim` (a joined node): returns the new id.
async fn wipe_once(
    s: &mut Setup,
    victim: u64,
    first: bool,
    out: &mut String,
) -> Result<u64, ScenarioFailure> {
    let before = s.load.acked();
    s.load.refresh(&s.c, &[victim]);
    s.c.kill9(victim).await.map_err(hf("kill -9"))?;
    if first {
        s.c.make_ephemeral_disk(victim, SEED)
            .await
            .map_err(hf("make_ephemeral_disk"))?;
    }
    let t_restart = Instant::now(); // clock-exempt: measurement
    let new =
        s.c.wipe_data_dir_and_restart(victim)
            .await
            .map_err(hf("wipe and restart"))?;
    let t_joined = t_restart.elapsed();
    if new == victim {
        return Err(f("membership", format!("the node kept id {victim}")));
    }
    s.load.refresh(&s.c, &[]);
    let removed_after = wait_removed(&s.c, victim).await?;
    let rf = wait_rf3(&s.c, &[victim]).await?;
    s.load
        .wait_acked(20, RUN_T)
        .await
        .map_err(|e| f("workload", format!("no new acks after the wipe: {e}")))?;
    let during_after = s.load.acked() - before;
    let st = status(&s.c, SEED)
        .await
        .ok_or_else(|| f("availability", "no cluster status"))?;
    if state_of(&st, new).as_deref() != Some("active") {
        return Err(f(
            "membership",
            format!("new member {new} not active: {st}"),
        ));
    }
    let _ = writeln!(
        out,
        "wipe: node {victim} -> {new}; restart to joined+ready {t_joined:?}; tombstone {removed_after:?} after; RF 3 {rf:?} after; acked since the kill {during_after} (before: {before})"
    );
    Ok(new)
}

/// Every member state of the live view: exactly `n` non-removed members share the
/// advertised cluster address of node `id`.
async fn one_live_at_address(c: &ProcCluster, id: u64) -> Result<usize, ScenarioFailure> {
    let st = status(c, SEED)
        .await
        .ok_or_else(|| f("availability", "no cluster status"))?;
    let addr = st["members"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|m| m["node_id"].as_u64() == Some(id))
        .and_then(|m| m["cluster_addr"].as_str().map(str::to_owned))
        .ok_or_else(|| f("membership", format!("no cluster_addr for {id}: {st}")))?;
    let at: Vec<&Value> = st["members"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| m["cluster_addr"].as_str() == Some(addr.as_str()))
        .collect();
    let live = at.iter().filter(|m| m["state"] != "removed").count();
    let tomb = at.len() - live;
    if live != 1 {
        return Err(f(
            "membership",
            format!("{live} live members at {addr} (want 1): {st}"),
        ));
    }
    Ok(tomb)
}

/// Negative control: a join request through the CLI with the LIVE member's cluster address
/// (fresh data dir, `--replace-same-advertise`) must be refused `member_alive`, membership
/// unchanged.
async fn live_twin_refused(
    s: &Setup,
    live_id: u64,
    out: &mut String,
) -> Result<(), ScenarioFailure> {
    let before = status(&s.c, SEED)
        .await
        .ok_or_else(|| f("availability", "no cluster status"))?;
    let addr = before["members"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|m| m["node_id"].as_u64() == Some(live_id))
        .and_then(|m| m["cluster_addr"].as_str().map(str::to_owned))
        .ok_or_else(|| f("membership", format!("no cluster_addr for {live_id}")))?;
    let (st, tok) = post(&s.c, SEED, "/v1/cluster/tokens", &json!({}))
        .await
        .ok_or_else(|| f("availability", "token request unanswered"))?;
    if !(200..300).contains(&st) {
        return Err(f("harness", format!("token: {st} {tok}")));
    }
    let bin = ostro_repl_conformance::harness::process::failpoint_bin()
        .ok_or_else(|| f("harness", "no ostro binary"))?;
    let dir = tempfile::tempdir().map_err(|e| f("harness", e.to_string()))?;
    let mut cmd = std::process::Command::new(&bin);
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("OSTRO_") {
            cmd.env_remove(&k);
        }
    }
    cmd.env_remove("FAILPOINTS")
        .args(["cluster", "join", &s.c.client(SEED).base_url])
        .args(["--token", tok["token"].as_str().unwrap_or_default()])
        .args(["--ca-hash", tok["ca_hash"].as_str().unwrap_or_default()])
        .arg("--data")
        .arg(dir.path().join("twin"))
        .args(["--advertise-api", "127.0.0.1:1"])
        .args(["--advertise-cluster", &addr])
        .arg("--replace-same-advertise")
        .arg("--no-start");
    let o = tokio::task::spawn_blocking(move || cmd.output())
        .await
        .map_err(|e| f("harness", e.to_string()))?
        .map_err(|e| f("harness", format!("spawn ostro cluster join: {e}")))?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    // The CLI prints the 412 message ("member N still has contact; refusing to replace it"),
    // not the `member_alive` code (asserted at the REST level by p15_replace_join).
    if o.status.success() || !(text.contains("HTTP 412") && text.contains("still has contact")) {
        return Err(f(
            "negative-control",
            format!(
                "live twin at {addr} was not refused member_alive (exit {}): {text}",
                o.status
            ),
        ));
    }
    let after = status(&s.c, SEED)
        .await
        .ok_or_else(|| f("availability", "no cluster status"))?;
    if members(&before) != members(&after) {
        return Err(f(
            "negative-control",
            format!("membership changed by a refused join: {before} -> {after}"),
        ));
    }
    let _ = writeln!(
        out,
        "negative control: live twin at {addr} refused (412 member_alive: still has contact); members unchanged ({:?})",
        members(&after)
    );
    Ok(())
}

/// Stop the load, then the unchanged oracles over everything acknowledged; hands the
/// cluster back with the verdict (a failing run keeps its dirs).
async fn finish(
    s: Setup,
    audit_elections: bool,
    out: &mut String,
) -> (ProcCluster, Result<(), ScenarioFailure>) {
    let Setup { c, load, .. } = s;
    let r = async {
        let res = load.finish(RUN_T).await?;
        let _ = writeln!(out, "load: {}", res.line());
        res.verdict()?;
        let oc = outcomes(&c, &res.runs).await;
        let _ = writeln!(
            out,
            "outcomes (acked before, during, after the wipes): {}",
            oc.line()
        );
        oc.verdict()?;
        let nodes = live(&c);
        let fc = final_checks(&c, &nodes, &res.acks()).await?;
        let _ = writeln!(
            out,
            "final checks{}: {fc}",
            if audit_elections {
                " (incl. ISR-only election audit)"
            } else {
                ""
            }
        );
        Ok::<(), ScenarioFailure>(())
    }
    .await;
    (c, r)
}

#[derive(Clone, Copy)]
enum Variant {
    Follower,
    Leader,
    Double,
}

async fn scenario(v: Variant, seed: u64, out: &mut String) -> Result<(), ScenarioFailure> {
    let mut s = setup(seed, out).await?;
    let r = body(v, &mut s, out).await;
    if r.is_err() {
        for n in s.c.node_ids() {
            println!("--- node {n} log tail ---\n{}", s.c.log_tail(n, 60));
            let log = std::fs::read_to_string(s.c.log_path(n)).unwrap_or_default();
            let warn: Vec<&str> = log
                .lines()
                .filter(|l| l.contains(" WARN ") || l.contains(" ERROR "))
                .collect();
            let from = warn.len().saturating_sub(40);
            println!(
                "--- node {n} last warnings ---\n{}",
                warn[from..].join("\n")
            );
        }
        s.c.stop_keeping_on_failure(true, TEST).await;
        return r;
    }
    let (c, r) = finish(s, matches!(v, Variant::Leader), out).await;
    c.stop_keeping_on_failure(r.is_err(), TEST).await;
    r
}

async fn body(v: Variant, s: &mut Setup, out: &mut String) -> Result<(), ScenarioFailure> {
    let joiners = s.joined.clone();
    if matches!(v, Variant::Leader) {
        // Placement starts with the seed leading every partition: ask for a leader
        // rebalance until a joiner leads something, so the wipe really hits a leader.
        let t0 = Instant::now(); // clock-exempt: test timeout
        loop {
            let led = published_all(&s.c)
                .iter()
                .any(|a| joiners.contains(&a.leader));
            if led {
                break;
            }
            if t0.elapsed() > Duration::from_secs(90) {
                return Err(f(
                    "precondition",
                    "no joiner leads a partition 90 s after POST /v1/cluster/rebalance",
                ));
            }
            let _ = post(&s.c, SEED, "/v1/cluster/rebalance", &json!({})).await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    let victim = pick(&s.c, &joiners, matches!(v, Variant::Leader));
    let leads: Vec<u64> = published_all(&s.c)
        .iter()
        .filter(|a| a.leader == victim)
        .map(|a| u64::from(a.partition))
        .collect();
    let _ = writeln!(out, "victim: joiner {victim}, leads partitions {leads:?}");
    if matches!(v, Variant::Leader) && leads.is_empty() {
        return Err(f("precondition", "the chosen victim leads no partition"));
    }
    let new = wipe_once(s, victim, true, out).await?;
    if matches!(v, Variant::Leader) {
        let led = published_all(&s.c)
            .iter()
            .filter(|a| leads.contains(&u64::from(a.partition)))
            .all(|a| a.leader != 0 && a.leader != victim);
        if !led {
            return Err(f(
                "election",
                "a partition of the wiped node has no new leader",
            ));
        }
    }
    let tomb = one_live_at_address(&s.c, new).await?;
    let _ = writeln!(out, "tombstones at the address: {tomb}, one live member");
    if matches!(v, Variant::Follower) {
        live_twin_refused(s, new, out).await?;
    }
    if matches!(v, Variant::Double) {
        let new2 = wipe_once(s, new, false, out).await?;
        let tomb = one_live_at_address(&s.c, new2).await?;
        if tomb != 2 {
            return Err(f(
                "membership",
                format!("{tomb} tombstones at the address, want 2"),
            ));
        }
        let _ = writeln!(
            out,
            "double wipe: {victim} -> {new} -> {new2}; {tomb} tombstones, one live member"
        );
    }
    Ok(())
}

async fn run(v: Variant, seed: u64, name: &str) {
    if let Some(skip) = skip_reason() {
        println!("{skip}");
        return;
    }
    let t0 = Instant::now(); // clock-exempt: measurement
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{TEST}::{name} (15-08, tier C): 3 nodes RF 3 + load -> SIGKILL a joiner, delete its data dir, restart (ephemeral + auto_join)\n{}",
        host_line()
    );
    let r = scenario(v, seed, &mut out).await;
    let _ = writeln!(
        out,
        "result: {}; elapsed {:?}",
        match &r {
            Ok(()) => "PASS".to_owned(),
            Err(e) => format!("FAIL {e}"),
        },
        t0.elapsed()
    );
    println!("{out}");
    write_report(&format!("{TEST}/{name}"), &out);
    r.expect(name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "tier C: needs the failpoint binary (cargo build -p ostro --features failpoints --target-dir target/failpoints)"]
async fn wipe_follower_only_node() {
    run(Variant::Follower, 4001, "wipe_follower_only_node").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "tier C: needs the failpoint binary (cargo build -p ostro --features failpoints --target-dir target/failpoints)"]
async fn wipe_leader_of_partitions() {
    run(Variant::Leader, 4002, "wipe_leader_of_partitions").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "tier C: needs the failpoint binary (cargo build -p ostro --features failpoints --target-dir target/failpoints)"]
async fn double_wipe_same_address() {
    run(Variant::Double, 4003, "double_wipe_same_address").await;
}
