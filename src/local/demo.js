// End-to-end demo of the CloudStream pipeline, in-memory, no AWS account.
//
// Run with: npm run demo
//
// It shows, in order:
//   1. Ingest: an S3 object fans out into individual SQS messages.
//   2. Idempotency: the same record delivered twice is stored once.
//   3. Resilience: injected transient failures are recovered via retries + DLQ.

import { buildPipeline } from "./orchestrator.js";

function banner(title) {
  console.log("\n" + "=".repeat(64));
  console.log("  " + title);
  console.log("=".repeat(64));
}

async function main() {
  banner("1. INGEST  -  S3 object fans out to SQS");
  {
    const p = buildPipeline();
    const records = Array.from({ length: 5 }, (_, i) => JSON.stringify({ id: `rec-${i}`, value: i }));
    const res = await p.ingestObject("cloudstream-ingest", "batch-001.jsonl", records);
    console.log(`  Uploaded 1 file with 5 records -> queued ${res.recordsQueued} SQS messages`);
    const drain = await p.drain();
    console.log(`  Processor drained the queue -> ${drain.processed} records stored in DynamoDB`);
    console.log(`  DynamoDB item count: ${p.dynamo.size}`);
  }

  banner("2. IDEMPOTENCY  -  same record twice is stored once");
  {
    const p = buildPipeline();
    const dup = JSON.stringify({ id: "rec-dup", value: 42 });
    // Deliver the SAME record three times (simulating at-least-once redelivery).
    await p.ingestObject("cloudstream-ingest", "dupes.jsonl", [dup, dup, dup]);
    await p.drain();
    console.log(`  Delivered the same record 3 times`);
    console.log(`  DynamoDB item count: ${p.dynamo.size}  (expected 1)`);
    console.log(`  Conditional writes rejected as duplicates: ${p.dynamo.conditionalRejections}  (expected 2)`);
  }

  banner("3. RESILIENCE  -  transient failures recovered via retry + DLQ");
  {
    // 15% of DynamoDB writes and 10% of SQS sends fail transiently.
    const p = buildPipeline({ dynamoFailureRate: 0.15, sqsFailureRate: 0.10, maxReceiveCount: 3 });
    const records = Array.from({ length: 200 }, (_, i) => JSON.stringify({ id: `r-${i}`, value: i }));
    await p.ingestObject("cloudstream-ingest", "load.jsonl", records);
    await p.drain();
    const beforeDlq = p.dynamo.size;
    const dlqRes = await p.runDlq();
    const total = p.dynamo.size;
    console.log(`  200 unique records, 15% transient write-failure rate`);
    console.log(`  Stored on main path:        ${beforeDlq}`);
    console.log(`  Dead-lettered then retried: ${dlqRes.recovered} recovered, ${dlqRes.parked.length} parked`);
    console.log(`  Final stored total:         ${total} / 200`);
    console.log(`  Delivery reliability:       ${((total / 200) * 100).toFixed(2)}%`);
  }

  console.log("\nDone. Every record above flowed through the same handler code that deploys to AWS.\n");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
