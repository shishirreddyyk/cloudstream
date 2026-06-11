# CloudStream — Serverless Data Ingestion Pipeline (AWS)

An event-driven data ingestion pipeline: files land in S3, are fanned out to
SQS, processed by Lambda, and written to DynamoDB with **idempotent** writes, a
**dead-letter queue**, and **exponential-backoff retry**. It runs end-to-end on
your laptop with **no AWS account** (in-memory mode), and deploys to **real AWS**
via Terraform — the handler code is identical in both.

```
                 ObjectCreated                 event source mapping
   S3 bucket  ───────────────▶  Ingest λ  ──▶  SQS work queue  ──▶  Processor λ
 (raw files)                   (fan out)        │                    │
                                                │ after N receives   │ conditional
                                                ▼                    ▼  write
                                          SQS dead-letter      DynamoDB (recordId)
                                                │                idempotent
                                                ▼
                                          DLQ Retry λ  (exponential backoff)
```

## Why it's built this way

- **S3 → SQS fan-out** decouples ingestion from processing. A single large
  upload becomes many small queue messages the processor fleet drains at its own
  pace, so bursts don't overwhelm the database.
- **SQS gives at-least-once delivery** — a record can be delivered more than
  once. The processor handles that with an **idempotent conditional write**
  (`attribute_not_exists(recordId)`): a duplicate fails the condition and is
  treated as already-stored. That turns at-least-once delivery into
  exactly-once *persistence* with no distributed locks.
- **Dead-letter queue** catches messages that fail repeatedly (a longer
  downstream outage) instead of losing them or retrying forever.
- **Exponential backoff with jitter** on DLQ retries gives the downstream time
  to recover and avoids a thundering herd.
- Anything that still fails after the final retry is **parked**, not dropped.

## Run it locally (no AWS account)

```bash
npm install
npm test        # unit + end-to-end tests (idempotency, backoff, DLQ recovery)
npm run demo    # watch ingest, idempotency, and failure-recovery in action
npm run loadtest   # push 50k records, print throughput + reliability
```

The load test injects a transient failure rate and reports the real numbers from
**your** run. Override the defaults:

```bash
RECORDS=100000 FAILURE_RATE=0.1 npm run loadtest
```

## Deploy to real AWS

The handlers are wired to the AWS SDK in `src/lib/clients.js`; the local mode
swaps in in-memory fakes via dependency injection. To deploy:

1. Build a zip of `src/` (thin Lambda entrypoints that call the real clients).
2. `cd infra && terraform init && terraform apply`.

Terraform provisions the S3 bucket, SQS work queue + DLQ (with redrive policy),
DynamoDB table, the three Lambdas, the event-source mappings, IAM, and a
CloudWatch alarm for a non-empty DLQ. (You can also point the SDK at LocalStack
by setting `AWS_ENDPOINT_URL` to run against emulated AWS locally.)

## Project layout

```
src/handlers/   ingest.js, processor.js, dlqRetry.js   (real Lambda handlers, DI)
src/lib/        clients.js (AWS SDK), fakes.js (in-memory), backoff.js
src/local/      orchestrator.js, demo.js, loadtest.js  (local driver)
test/           pipeline.test.js                        (node --test)
infra/          main.tf                                 (Terraform)
```

## Interview-defense notes (read before you list this)

Be ready to explain, in your own words:

- **At-least-once vs exactly-once.** SQS standard queues deliver at least once;
  you get effectively-once *persistence* via the idempotent conditional write.
  You did not achieve exactly-once *delivery* (that's much harder) — be precise.
- **Why the conditional write makes it idempotent.** `attribute_not_exists`
  fails the second write of the same `recordId`; the processor treats that as
  success. No locks, no read-before-write race.
- **Why SQS and not Kinesis.** SQS = decoupled work queue with per-message
  retry + DLQ, great for independent records. Kinesis = ordered, sharded stream
  for high-throughput ordered processing / replay. This workload is independent
  records needing retry isolation → SQS fits.
- **maxReceiveCount / redrive.** A message moves to the DLQ after N failed
  receives; that's the boundary between "retry on the main queue" and "needs
  special handling."
- **Backoff + jitter.** Why immediate retries are harmful and how full jitter
  de-synchronizes retries.
- **What's still naive.** Single shared IAM role (should be per-function),
  no batching of DynamoDB writes, in-memory mode is single-process. Knowing the
  limitations is as important as the design.

The numbers on your resume should be the ones `npm run loadtest` prints on your
machine — not any other figures.
