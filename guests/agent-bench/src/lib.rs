//! Storage-footprint bench guest: an "AI agent" that parks
//! (`crates/ostro-server/tests/footprint.rs`, modelled on durable-bench's parked-agent case).
//!
//! Input `{"base_url", "agent": u64, "llm_calls": 5, "tool_calls": 2, "prompt_bytes": 10240}`.
//!
//! The agent makes `llm_calls` `POST {base_url}/llm` calls. Every request body is a chat
//! completion request of about `prompt_bytes` bytes: a deterministic system prompt (pseudo
//! natural-language text seeded by `agent`) plus every earlier response, so each request
//! repeats the previous context like a real agent loop. After LLM calls 2 and 4 (while
//! `tool_calls` remain) it calls `POST {base_url}/tool` with a small body (the mock answers
//! with about 24 KB). Then it waits for signal `"go"` with no timeout (it parks: the wait
//! evicts the activation) and returns the number of calls made.

use ostro_sdk::prelude::*;

/// `agent-bench` input.
#[derive(Debug, Deserialize)]
pub struct Input {
    pub base_url: String,
    #[serde(default)]
    pub agent: u64,
    #[serde(default = "five")]
    pub llm_calls: u32,
    #[serde(default = "two")]
    pub tool_calls: u32,
    #[serde(default = "ten_kib")]
    pub prompt_bytes: usize,
}

fn five() -> u32 {
    5
}
fn two() -> u32 {
    2
}
fn ten_kib() -> usize {
    10 * 1024
}

const WORDS: &[&str] = &[
    "the", "agent", "should", "answer", "user", "question", "with", "care", "and", "use",
    "tools", "when", "needed", "context", "document", "search", "result", "summary", "of",
    "a", "to", "in", "is", "for", "that", "this", "on", "are", "be", "as", "by", "from",
    "customer", "order", "invoice", "account", "shipping", "address", "status", "refund",
    "policy", "please", "provide", "details", "about", "latest", "request", "system",
    "assistant", "message", "role", "content", "function", "call", "arguments", "weather",
    "today", "tomorrow", "price", "product", "inventory", "warehouse", "delivery", "date",
    "time", "zone", "report", "quarterly", "revenue", "growth", "team", "meeting", "notes",
    "action", "items", "follow", "up", "email", "draft", "reply", "politely", "concise",
];

/// Deterministic pseudo text of about `n` bytes (xorshift over [`WORDS`]).
fn text(seed: u64, n: usize) -> String {
    let mut s = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut out = String::with_capacity(n + 16);
    while out.len() < n {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        out.push_str(WORDS[(s % WORDS.len() as u64) as usize]);
        out.push(if s % 11 == 0 { '.' } else { ' ' });
    }
    out.truncate(n);
    out
}

#[workflow(name = "agent-bench", version = 1)]
pub fn agent_bench(ctx: &Ctx, input: Input) -> Result<serde_json::Value, WorkflowError> {
    let mut history: Vec<serde_json::Value> = Vec::new();
    let mut tools_left = input.tool_calls;
    let mut calls = 0u32;
    for i in 0..input.llm_calls {
        let hist_len: usize = history.iter().map(|m| m.to_string().len()).sum();
        let system = text(input.agent, input.prompt_bytes.saturating_sub(hist_len + 96));
        let mut messages = vec![json!({"role": "system", "content": system})];
        messages.extend(history.iter().cloned());
        messages.push(json!({"role": "user", "content": format!("step {i}")}));
        let req = json!({"model": "bench-model", "messages": messages});
        let resp = ctx
            .http()
            .post(format!("{}/llm", input.base_url))
            .json(&req)?
            .send()
            .wait()?;
        calls += 1;
        let answer: serde_json::Value =
            serde_json::from_slice(&resp.body).unwrap_or(serde_json::Value::Null);
        history.push(json!({"role": "assistant", "content": answer["content"].clone()}));
        if tools_left > 0 && i % 2 == 1 {
            tools_left -= 1;
            let tool = ctx
                .http()
                .post(format!("{}/tool", input.base_url))
                .json(&json!({"tool": "search", "query": format!("agent {} step {i}", input.agent)}))?
                .send()
                .wait()?;
            calls += 1;
            // Keep only a short digest of the tool output in the context (like a summariser).
            let n = tool.body.len();
            history.push(json!({"role": "tool", "content": format!("{n} bytes of results")}));
        }
    }
    let _go: serde_json::Value = ctx.wait_signal("go", None).wait()?;
    Ok(json!({ "calls": calls }))
}

ostro_sdk::export!(AgentBenchWorkflow);
