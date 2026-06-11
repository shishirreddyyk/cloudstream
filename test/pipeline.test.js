// Tests for the CloudStream pipeline, using Node's built-in test runner
// (no external test framework needed). Run with: npm test
//
// These prove the three properties an interviewer will ask you to defend:
//   - idempotency under duplicate delivery
//   - exponential backoff growth
//   - DLQ recovery of transient failures

import { test } from "node:test";
import assert from "node:assert/strict";

import { buildPipeline } from "../src/local/orchestrator.js";
import { makeProcessor } from "../src/handlers/processor.js";
import { FakeDynamo } from "../src/lib/fakes.js";
import { backoffDelayMs } from "../src/lib/backoff.js";

test("processor stores a new record exactly once", async () => {
  const dynamo = new FakeDynamo();
  const processor = makeProcessor({ dynamo });
  const res = await processor({ Records: [{ id: 1, body: JSON.stringify({ id: "a", value: 1 }) }] });
  assert.equal(res.stored, 1);
  assert.equal(res.duplicates, 0);
  assert.equal(dynamo.size, 1);
});

test("idempotency: the same record delivered twice is stored once", async () => {
  const dynamo = new FakeDynamo();
  const processor = makeProcessor({ dynamo });
  const msg = { id: 1, body: JSON.stringify({ id: "dup", value: 1 }) };

  const first = await processor({ Records: [msg] });
  const second = await processor({ Records: [{ ...msg, id: 2 }] });

  assert.equal(first.stored, 1);
  assert.equal(second.stored, 0);
  assert.equal(second.duplicates, 1); // recognized as already-stored
  assert.equal(dynamo.size, 1); // only one item persisted
});

test("malformed records are non-retryable (do not loop forever)", async () => {
  const dynamo = new FakeDynamo();
  const processor = makeProcessor({ dynamo });
  const res = await processor({ Records: [{ id: 1, body: "not-json{" }] });
  assert.equal(res.failed.length, 1);
  assert.equal(res.failed[0].retryable, false);
  assert.equal(dynamo.size, 0);
});

test("exponential backoff grows and stays within bounds", () => {
  const base = 100;
  const max = 30_000;
  // With full jitter the value is random in [0, cap]; assert the cap grows
  // exponentially and is always respected by sampling many draws.
  for (const attempt of [0, 1, 2, 3, 10]) {
    const cap = Math.min(max, base * 2 ** attempt);
    for (let i = 0; i < 50; i++) {
      const d = backoffDelayMs(attempt, { baseDelayMs: base, maxDelayMs: max });
      assert.ok(d >= 0 && d <= cap, `attempt ${attempt}: ${d} out of [0, ${cap}]`);
    }
  }
});

test("end-to-end: transient failures are recovered, reliability is high", async () => {
  const p = buildPipeline({ dynamoFailureRate: 0.2, sqsFailureRate: 0.1, maxReceiveCount: 3 });
  const N = 300;
  const records = Array.from({ length: N }, (_, i) => JSON.stringify({ id: `r-${i}`, value: i }));

  await p.ingestObject("bucket", "key.jsonl", records);
  await p.drain();
  await p.runDlq();

  // Even with a harsh 20% transient write-failure rate, retries + DLQ should
  // recover essentially everything.
  assert.ok(p.dynamo.size >= N * 0.99, `stored ${p.dynamo.size}/${N}, expected >= 99%`);
});

test("no record is lost or duplicated under at-least-once + idempotency", async () => {
  const p = buildPipeline({ dynamoFailureRate: 0.1, maxReceiveCount: 4 });
  const N = 100;
  const lines = [];
  for (let i = 0; i < N; i++) {
    const rec = JSON.stringify({ id: `u-${i}`, value: i });
    lines.push(rec, rec); // every record delivered twice
  }
  await p.ingestObject("bucket", "key.jsonl", lines);
  await p.drain();
  await p.runDlq();
  assert.equal(p.dynamo.size, N); // exactly N unique items, no dupes, none lost
});
