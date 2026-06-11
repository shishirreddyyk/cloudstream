// DLQ Retry Lambda - triggered on a schedule (or by the DLQ) to drain the
// dead-letter queue.
//
// Messages reach the DLQ only after the processor failed them maxReceiveCount
// times. That usually means a *longer* transient outage (a downstream service
// was down for a while), not a permanent bug. So instead of giving up, this
// handler reprocesses DLQ messages with exponential backoff between attempts,
// giving the downstream time to recover. Anything that still fails after the
// final attempt is genuinely stuck and is surfaced for human inspection rather
// than silently dropped.
//
// Reusing the same processor here (not a copy) guarantees the retry path has
// the exact same idempotency guarantees as the main path.

import { backoffDelayMs, sleep } from "../lib/backoff.js";

export function makeDlqRetryHandler({ processor, maxAttempts = 5, baseDelayMs = 100 }) {
  return async function handler(dlqEvent) {
    const outcome = { recovered: 0, parked: [] };

    for (const message of dlqEvent.Records) {
      let succeeded = false;

      for (let attempt = 0; attempt < maxAttempts; attempt++) {
        if (attempt > 0) {
          await sleep(backoffDelayMs(attempt, { baseDelayMs }));
        }

        // Feed the single message through the real processor.
        const res = await processor({ Records: [message] });

        // stored or duplicate both mean the record is now durably persisted.
        if (res.stored + res.duplicates === 1) {
          outcome.recovered += 1;
          succeeded = true;
          break;
        }

        // A non-retryable failure (malformed) will never succeed - stop early.
        const failure = res.failed[0];
        if (failure && failure.retryable === false) break;
      }

      if (!succeeded) {
        // Genuinely stuck. Park it for a human / a "parking lot" store instead
        // of dropping it. In AWS this would write to a parked-records table or
        // raise a CloudWatch alarm.
        outcome.parked.push(message);
      }
    }

    return outcome;
  };
}
