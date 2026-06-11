// Processor Lambda - triggered by the SQS work queue.
//
// For each message it parses the record and writes it to DynamoDB with a
// conditional "put only if this recordId does not already exist" write. This is
// the heart of the pipeline's correctness story:
//
//   SQS gives at-least-once delivery. That means the SAME record can be handed
//   to the processor more than once (a consumer crashed after writing but
//   before deleting the message, a visibility timeout expired, etc.). If we did
//   a blind write, duplicates would overwrite or double-count. The conditional
//   write makes reprocessing a duplicate a harmless no-op: the second write
//   fails the condition, we recognize that as "already stored," and move on.
//   That converts at-least-once delivery into effectively exactly-once
//   *persistence* without any distributed locking.
//
// Return value classifies each message so the caller (the SQS event-source
// mapping in AWS, or the local runner in dev) knows what to delete vs. retry.

export function makeProcessor({ dynamo }) {
  return async function handler(sqsEvent) {
    const results = { stored: 0, duplicates: 0, failed: [] };

    for (const message of sqsEvent.Records) {
      let record;
      try {
        record = JSON.parse(message.body);
      } catch {
        // A record that can't be parsed will never succeed on retry, so we do
        // not throw (which would retry forever / DLQ it as "transient"). We
        // treat malformed input as a permanent, non-retryable failure.
        results.failed.push({ id: message.id, reason: "malformed", retryable: false });
        continue;
      }

      if (!record.id) {
        results.failed.push({ id: message.id, reason: "missing-id", retryable: false });
        continue;
      }

      try {
        await dynamo.putIfAbsent(record.id, {
          payload: record,
          ingestedAt: new Date().toISOString(),
        });
        results.stored += 1;
      } catch (err) {
        if (err.name === "ConditionalCheckFailedException") {
          // Duplicate - the record is already durably stored. Success.
          results.duplicates += 1;
        } else {
          // A transient error (throttling, timeout). Mark retryable so the
          // message goes back on the queue; after maxReceiveCount it lands in
          // the DLQ for the retry handler.
          results.failed.push({ id: message.id, reason: err.name, retryable: true });
        }
      }
    }

    return results;
  };
}
