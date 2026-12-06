// Large-payload probe guest for crates/ostro-engine/tests/ts_large_payload.rs: payload
// bytes must not make a TypeScript (QuickJS) workflow run out of fuel.
import { workflow, step } from "ostro";
import type { Ctx } from "ostro";

export { workflows } from "ostro";

// A JSON string payload of exactly `bytes` encoded bytes (two are the quotes).
const blob = (bytes: number): string => "x".repeat(Math.max(0, bytes - 2));

// One step whose output is `bytes` large, returning only its length.
workflow({ name: "big-step" }, async (_ctx: Ctx, input: { bytes: number }) => {
  const s = await step("big", () => blob(input.bytes));
  return s.length;
});

// A run result that is `bytes` large.
workflow({ name: "big-result" }, async (_ctx: Ctx, input: { bytes: number }) => blob(input.bytes));

// A large step output that is also the run result (two encodes of the payload).
workflow({ name: "big-both" }, async (_ctx: Ctx, input: { bytes: number }) => {
  return await step("big", () => blob(input.bytes));
});

// A large run input, decoded by the SDK.
workflow({ name: "big-input" }, async (_ctx: Ctx, input: { s: string }) => input.s.length);
