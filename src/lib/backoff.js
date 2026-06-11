// Exponential backoff with full jitter.
//
// When a message fails processing transiently (throttling, a brief network
// blip), retrying immediately tends to make things worse - every failed
// consumer retries at the same instant and hammers the downstream service.
// Exponential backoff spreads retries out over an exponentially growing
// window; "full jitter" randomizes within that window so retries from many
// consumers don't synchronize into a thundering herd.
//
// delay(attempt) = random_between(0, min(maxDelayMs, baseDelayMs * 2^attempt))
//
// This is the same strategy AWS recommends in its "Exponential Backoff and
// Jitter" guidance and is what the DLQ retry handler uses.

export function backoffDelayMs(attempt, { baseDelayMs = 100, maxDelayMs = 30_000 } = {}) {
  const exponential = Math.min(maxDelayMs, baseDelayMs * 2 ** attempt);
  // Full jitter: pick a random point in [0, exponential].
  return Math.floor(Math.random() * exponential);
}

// Small awaitable sleep used by the DLQ retry handler between attempts.
export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
