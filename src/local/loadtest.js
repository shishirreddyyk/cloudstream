// Load test - pushes a large batch through the pipeline and measures real
// throughput and end-to-end delivery reliability under an injected transient
// failure rate. The numbers it prints are the ones to put on your resume,
// because they come from YOUR run on YOUR machine.
//
// Run with: npm run loadtest
//   Optionally: RECORDS=100000 FAILURE_RATE=0.1 npm run loadtest

import { buildPipeline } from "./orchestrator.js";

const RECORDS = Number(process.env.RECORDS || 50_000);
const FAILURE_RATE = Number(process.env.FAILURE_RATE || 0.05); // 5% transient
const DUPLICATE_RATE = 0.02; // 2% of messages are redelivered (at-least-once)

async function main() {
  console.log(`\nCloudStream load test`);
  console.log(`  records=${RECORDS}  transientFailureRate=${FAILURE_RATE}  duplicateRate=${DUPLICATE_RATE}\n`);

  const p = buildPipeline({
    dynamoFailureRate: FAILURE_RATE,
    sqsFailureRate: FAILURE_RATE / 2,
    maxReceiveCount: 4,
  });

  // Build the records, injecting some duplicates to exercise idempotency.
  const lines = [];
  for (let i = 0; i < RECORDS; i++) {
    const rec = JSON.stringify({ id: `rec-${i}`, value: Math.random() });
    lines.push(rec);
    if (Math.random() < DUPLICATE_RATE) lines.push(rec); // redelivered copy
  }

  const start = Date.now();

  await p.ingestObject("cloudstream-ingest", "loadtest.jsonl", lines);
  await p.drain({ batchSize: 10 });
  const recoveredFromDlq = await p.runDlq();

  const elapsedSec = (Date.now() - start) / 1000;
  const stored = p.dynamo.size;
  const reliability = (stored / RECORDS) * 100;
  const throughput = Math.round(lines.length / elapsedSec);

  console.log("=".repeat(64));
  console.log(`  Messages enqueued (incl. duplicates): ${lines.length}`);
  console.log(`  Unique records:                       ${RECORDS}`);
  console.log(`  Duplicates suppressed (idempotency):  ${p.dynamo.conditionalRejections}`);
  console.log(`  Recovered from DLQ:                   ${recoveredFromDlq.recovered}`);
  console.log(`  Parked (unrecoverable):               ${recoveredFromDlq.parked.length}`);
  console.log("-".repeat(64));
  console.log(`  Unique records stored:                ${stored} / ${RECORDS}`);
  console.log(`  Delivery reliability:                 ${reliability.toFixed(3)}%`);
  console.log(`  Wall-clock time:                      ${elapsedSec.toFixed(2)}s`);
  console.log(`  Throughput:                           ${throughput.toLocaleString()} msgs/sec`);
  console.log("=".repeat(64));
  console.log(`\n  Resume-ready (use YOUR actual numbers above):`);
  console.log(`  "Processed ${RECORDS.toLocaleString()} records with ${reliability.toFixed(2)}% delivery`);
  console.log(`   reliability under a ${(FAILURE_RATE * 100).toFixed(0)}% injected transient-failure rate,`);
  console.log(`   using idempotent conditional writes, at-least-once SQS delivery,`);
  console.log(`   a dead-letter queue, and exponential-backoff retry."\n`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
