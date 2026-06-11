// Ingest Lambda - triggered by S3 ObjectCreated events.
//
// Flow: a file lands in the ingest S3 bucket -> S3 fires an ObjectCreated event
// -> this handler reads the object, splits it into individual records, and
// fans each record out to the SQS work queue. Decoupling ingestion (read the
// file) from processing (write each record) via a queue is what lets the
// pipeline absorb bursts: a single 10,000-record upload becomes 10,000 small
// queue messages that the processor fleet drains at its own pace.
//
// `makeIngestHandler` takes its dependencies as arguments so it can be wired
// with real AWS clients in Lambda or in-memory fakes in tests/demo.

export function makeIngestHandler({ s3, sqs }) {
  // The returned function has the standard AWS Lambda (event) => result shape.
  return async function handler(event) {
    let recordsQueued = 0;

    // An S3 event can carry multiple records (multiple objects).
    for (const record of event.Records) {
      const bucket = record.s3.bucket.name;
      const key = decodeURIComponent(record.s3.object.key.replace(/\+/g, " "));

      const body = await s3.getObject(bucket, key);

      // Each line is one JSON record (newline-delimited JSON / "JSON Lines").
      const lines = body.split("\n").map((l) => l.trim()).filter(Boolean);

      for (const line of lines) {
        // We pass the raw line straight through to SQS. Parsing/validation is
        // the processor's job; the ingest handler stays thin and fast so the
        // S3 event completes quickly.
        await sqs.sendMessage(line);
        recordsQueued += 1;
      }
    }

    return { recordsQueued };
  };
}
