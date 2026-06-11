// In-memory fakes for S3, SQS, and DynamoDB.
//
// The point of these is that the SAME handler code that runs in AWS Lambda can
// run on a laptop with no AWS account, no Docker, and no network. The handlers
// never import these directly - they receive whichever client they are given
// (dependency injection). In AWS we inject the real AWS SDK clients
// (src/lib/clients.js); in local demo/tests we inject these fakes.
//
// Each fake mimics only the few operations the pipeline uses, and the shape of
// those operations matches the real AWS SDK v3 command interface closely enough
// that the handler logic is identical in both environments.
//
// The fakes can also inject *transient* failures at a configurable rate. That
// is how the load test demonstrates the reliability machinery: without retries
// and a DLQ, an X% transient failure rate would lose X% of records; with them,
// almost everything is eventually delivered.

// ---------------------------------------------------------------------------
// Fake S3: a map of "key -> body string". Raw ingest files land here.
// ---------------------------------------------------------------------------
export class FakeS3 {
  constructor() {
    this.objects = new Map();
  }

  putObject(key, body) {
    this.objects.set(key, body);
  }

  // Mirrors @aws-sdk/client-s3 GetObjectCommand usage in the ingest handler.
  async getObject(key) {
    if (!this.objects.has(key)) {
      const err = new Error(`NoSuchKey: ${key}`);
      err.name = "NoSuchKey";
      throw err;
    }
    return this.objects.get(key);
  }
}

// ---------------------------------------------------------------------------
// Fake SQS: a FIFO-ish array of messages with a visibility/redrive model.
//
// Real SQS gives a message up to `maxReceiveCount` deliveries; if it is still
// not deleted after that, SQS moves it to the dead-letter queue. We model that
// with a per-message `receiveCount`, and a redrive policy that ships poison
// messages to an attached DLQ.
// ---------------------------------------------------------------------------
export class FakeSQS {
  constructor({ name = "queue", maxReceiveCount = 3, deadLetterQueue = null, failureRate = 0 } = {}) {
    this.name = name;
    this.messages = [];
    this.maxReceiveCount = maxReceiveCount;
    this.deadLetterQueue = deadLetterQueue;
    this.failureRate = failureRate; // probability a send() transiently fails
    this._id = 0;
  }

  // Mirrors SendMessageCommand. May transiently fail to exercise ingest retries.
  async sendMessage(body) {
    if (Math.random() < this.failureRate) {
      const err = new Error("ServiceUnavailable: transient SQS send failure");
      err.name = "ServiceUnavailable";
      throw err;
    }
    this.messages.push({ id: ++this._id, body, receiveCount: 0 });
  }

  // Pull up to `max` messages (a batch), incrementing their receive count.
  async receive(max = 10) {
    const batch = this.messages.splice(0, max);
    for (const m of batch) m.receiveCount += 1;
    return batch;
  }

  // Deleting a message acknowledges successful processing (the happy path).
  async deleteMessage(id) {
    this.messages = this.messages.filter((m) => m.id !== id);
  }

  // Return a failed message to the queue, or redrive to the DLQ once it has
  // exceeded maxReceiveCount. This is the core at-least-once + DLQ behavior.
  async nack(message) {
    if (message.receiveCount >= this.maxReceiveCount) {
      if (this.deadLetterQueue) {
        this.deadLetterQueue.messages.push({ ...message, receiveCount: 0 });
      }
      return "dead-lettered";
    }
    this.messages.push(message);
    return "requeued";
  }

  get depth() {
    return this.messages.length;
  }
}

// ---------------------------------------------------------------------------
// Fake DynamoDB: a single-table key/value store that honors a conditional
// "put only if this id does not already exist" - the mechanism that makes the
// processor idempotent under at-least-once delivery.
// ---------------------------------------------------------------------------
export class FakeDynamo {
  constructor({ failureRate = 0 } = {}) {
    this.items = new Map();
    this.failureRate = failureRate; // probability a write transiently fails
    this.conditionalRejections = 0; // count of duplicate suppressions (observability)
  }

  // Mirrors a PutItem with ConditionExpression "attribute_not_exists(recordId)".
  // If the id is already present, throw a ConditionalCheckFailedException, just
  // like DynamoDB. The processor treats that as success (the record is already
  // durably stored), which is what makes reprocessing a duplicate a no-op.
  async putIfAbsent(recordId, item) {
    if (Math.random() < this.failureRate) {
      const err = new Error("ProvisionedThroughputExceeded: transient write failure");
      err.name = "ProvisionedThroughputExceeded";
      throw err;
    }
    if (this.items.has(recordId)) {
      this.conditionalRejections += 1;
      const err = new Error("ConditionalCheckFailedException");
      err.name = "ConditionalCheckFailedException";
      throw err;
    }
    this.items.set(recordId, item);
  }

  get size() {
    return this.items.size;
  }
}
