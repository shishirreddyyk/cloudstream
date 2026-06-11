// Local pipeline orchestrator.
//
// In AWS, the wiring between services is declarative: S3 -> Lambda and
// SQS -> Lambda are "event source mappings" managed by the platform. Locally we
// have to drive that loop ourselves. This module stands in for the AWS plumbing
// so the exact same handler code runs end-to-end on a laptop.
//
// It builds the fakes, wires the three handlers to them, and exposes:
//   - ingestObject(): simulate an S3 upload + ObjectCreated event
//   - drain(): pull SQS batches and run the processor until the queue empties,
//              honoring at-least-once retries and DLQ redrive
//   - runDlq(): run the DLQ retry handler over whatever landed in the DLQ

import { FakeS3, FakeSQS, FakeDynamo } from "../lib/fakes.js";
import { makeIngestHandler } from "../handlers/ingest.js";
import { makeProcessor } from "../handlers/processor.js";
import { makeDlqRetryHandler } from "../handlers/dlqRetry.js";

export function buildPipeline({ sqsFailureRate = 0, dynamoFailureRate = 0, maxReceiveCount = 3 } = {}) {
  const s3 = new FakeS3();
  const dlq = new FakeSQS({ name: "dlq" });
  const queue = new FakeSQS({ name: "main", maxReceiveCount, deadLetterQueue: dlq, failureRate: sqsFailureRate });
  const dynamo = new FakeDynamo({ failureRate: dynamoFailureRate });

  // Ingest writes to SQS via a thin adapter matching the real client interface.
  // Individual sends retry on transient failure - this mirrors the AWS SDK's
  // built-in retry on a single SendMessage, and (critically) avoids replaying
  // an entire file when one message blips, which would duplicate every record.
  const ingest = makeIngestHandler({
    s3: { getObject: (bucket, key) => s3.getObject(`${bucket}/${key}`) },
    sqs: {
      sendMessage: async (body) => {
        for (let attempt = 0; attempt < 6; attempt++) {
          try {
            return await queue.sendMessage(body);
          } catch {
            // transient send failure - retry just this message
          }
        }
        throw new Error("SQS send failed after retries");
      },
    },
  });

  const processor = makeProcessor({ dynamo });
  const dlqRetry = makeDlqRetryHandler({ processor });

  return {
    s3, queue, dlq, dynamo,

    // Simulate an upload to S3 and the ObjectCreated event that follows.
    async ingestObject(bucket, key, lines) {
      s3.putObject(`${bucket}/${key}`, lines.join("\n"));
      return await ingest({ Records: [{ s3: { bucket: { name: bucket }, object: { key } } }] });
    },

    // Drain the work queue the way an SQS event-source mapping would: pull a
    // batch, run the processor, delete the messages it handled, and nack the
    // ones that failed transiently (which requeues or dead-letters them).
    async drain({ batchSize = 10 } = {}) {
      let processed = 0;
      while (queue.depth > 0) {
        const batch = await queue.receive(batchSize);
        const res = await processor({ Records: batch });

        const failedIds = new Set(res.failed.filter((f) => f.retryable).map((f) => f.id));
        const permanentIds = new Set(res.failed.filter((f) => !f.retryable).map((f) => f.id));

        for (const msg of batch) {
          if (failedIds.has(msg.id)) {
            await queue.nack(msg); // requeue or send to DLQ
          } else if (permanentIds.has(msg.id)) {
            await queue.deleteMessage(msg.id); // drop malformed (non-retryable)
          } else {
            await queue.deleteMessage(msg.id); // stored or duplicate -> ack
            processed += 1;
          }
        }
      }
      return { processed };
    },

    // Run the DLQ retry handler over everything that got dead-lettered.
    async runDlq() {
      if (dlq.depth === 0) return { recovered: 0, parked: [] };
      const batch = await dlq.receive(dlq.depth);
      return dlqRetry({ Records: batch });
    },
  };
}
