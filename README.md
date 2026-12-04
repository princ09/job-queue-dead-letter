# Job Queue with Retries and Dead-Letter Queue

A small background-job system modelled on what SQS and RabbitMQ (with a dead-letter exchange) give you: at-least-once delivery, priorities, delayed jobs, visibility timeout, exponential backoff, a dead-letter queue and redrive.

**Live demo:** https://princ09.github.io/job-queue-dead-letter/ (runs in your browser by default; switch "Engine" to use the real Node server)
**Live API (Render free tier, cold start up to ~50 s, in-memory, shared by all visitors, resets on restart):** https://job-queue-dead-letter.onrender.com (`POST /jobs`, `GET /stats /jobs /dlq /log`, `POST /dlq/:id/redrive`)

## Semantics (tested, see `test/queue.test.js`)
- `reserve` leases a job for `visibilityMs`. No `ack` before the lease expires means the worker is presumed dead and the job is retried.
- `nack` or timeout schedules a retry after `base * 2^(attempt-1)` ms (capped). After `maxAttempts` the job moves to the DLQ with its last error.
- Priority (lower number first), FIFO inside a priority. `dedupeKey` makes enqueue idempotent.
- `redrive` puts a dead job back with a fresh attempt budget.
- Delivery is at-least-once, so handlers must be idempotent. Pair with the idempotency pattern in https://github.com/princ09/wallet-ledger-service.

## Run
```bash
npm test
npm start     # HTTP API: POST /jobs {"fail":true}, GET /stats, GET /dlq, POST /dlq/:id/redrive
```

## Honest limits
The broker is in memory and single process: no persistence, no clustering. The scan in `reserve` is O(n). This project demonstrates the delivery semantics, not a replacement for Redis/RabbitMQ/Kafka. For Kafka-style consumers you would model retries as separate retry topics plus a DLT; the state machine here is the same.
