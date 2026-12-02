import test from 'node:test';
import assert from 'node:assert/strict';
import { JobQueue } from '../docs/queue.js';
const clock = () => { let t = 1000; const f = () => t; f.adv = (ms) => (t += ms); return f; };

test('priority then FIFO', () => {
  const q = new JobQueue({ now: clock() });
  q.enqueue('low', { priority: 9 }); q.enqueue('a', { priority: 1 }); q.enqueue('b', { priority: 1 });
  assert.deepEqual([q.reserve().payload, q.reserve().payload, q.reserve().payload], ['a', 'b', 'low']);
  assert.equal(q.reserve(), null);
});
test('delayed jobs are invisible until due', () => {
  const now = clock(), q = new JobQueue({ now }); q.enqueue('x', { delayMs: 500 });
  assert.equal(q.reserve(), null); now.adv(500); assert.equal(q.reserve().payload, 'x');
});
test('ack removes; double ack is false', () => {
  const q = new JobQueue({ now: clock() }); q.enqueue('x'); const j = q.reserve();
  assert.equal(q.ack(j.id), true); assert.equal(q.ack(j.id), false); assert.equal(q.stats().done, 1);
});
test('nack retries with exponential backoff then dead-letters', () => {
  const now = clock(), q = new JobQueue({ now, maxAttempts: 3, backoffBase: 100 }); q.enqueue('x');
  let j = q.reserve(); q.nack(j.id, 'boom'); assert.equal(q.reserve(), null);
  now.adv(100); j = q.reserve(); assert.equal(j.attempts, 2); q.nack(j.id, 'boom');
  now.adv(199); assert.equal(q.reserve(), null); now.adv(1); j = q.reserve(); q.nack(j.id, 'final');
  assert.equal(q.dlq.length, 1); assert.equal(q.dlq[0].lastError, 'final'); assert.equal(q.stats().ready, 0);
});
test('crashed worker: lease expires, job returns', () => {
  const now = clock(), q = new JobQueue({ now, visibilityMs: 1000, backoffBase: 10 }); q.enqueue('x'); q.reserve('dead-worker');
  now.adv(1001); assert.equal(q.reserve(), null); now.adv(10); assert.equal(q.reserve('w2').attempts, 2);
});
test('heartbeat extends the lease', () => {
  const now = clock(), q = new JobQueue({ now, visibilityMs: 1000 }); q.enqueue('x'); const j = q.reserve();
  now.adv(900); q.heartbeat(j.id); now.adv(900); assert.equal(q.reserve(), null); assert.equal(q.ack(j.id), true);
});
test('dedupe key makes enqueue idempotent; redrive revives dead job', () => {
  const q = new JobQueue({ now: clock(), maxAttempts: 1 }); const a = q.enqueue('x', { dedupeKey: 'k' }); const b = q.enqueue('x', { dedupeKey: 'k' });
  assert.equal(a.id, b.id); const j = q.reserve(); q.nack(j.id, 'bad'); assert.equal(q.dlq.length, 1);
  q.redrive(j.id); assert.equal(q.dlq.length, 0); assert.equal(q.reserve().attempts, 1);
});
test('worker pool processes everything, failing jobs end in DLQ', async () => {
  const q = new JobQueue({ maxAttempts: 2, backoffBase: 5 }); for (let i = 0; i < 20; i++) q.enqueue({ i });
  const { Worker } = await import('../docs/queue.js');
  const w = new Worker(q, async (j) => { if (j.payload.i % 5 === 0) throw new Error('bad ' + j.payload.i); }, { concurrency: 4, pollMs: 5 }).start();
  await new Promise(r => setTimeout(r, 400)); w.stop();
  assert.equal(q.stats().done, 16); assert.equal(q.dlq.length, 4);
});
