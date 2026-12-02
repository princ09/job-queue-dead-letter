// In-memory at-least-once job queue: priorities, delayed jobs, visibility timeout, retries with backoff, dead-letter queue.
// Same semantics as SQS / RabbitMQ with DLX. Clock is injectable so behaviour is testable.
export class JobQueue {
  constructor({ maxAttempts = 3, visibilityMs = 5000, backoffBase = 500, backoffCap = 30000, now = () => Date.now() } = {}) {
    Object.assign(this, { maxAttempts, visibilityMs, backoffBase, backoffCap, now });
    this.jobs = new Map(); this.seq = 0; this.dlq = []; this.log = []; this.done = new Set();
  }
  _ev(type, job, extra = '') { this.log.push({ t: this.now(), type, id: job.id, attempts: job.attempts, extra }); if (this.log.length > 500) this.log.shift(); }
  enqueue(payload, { priority = 5, delayMs = 0, dedupeKey = null, maxAttempts = this.maxAttempts } = {}) {
    if (dedupeKey) for (const j of this.jobs.values()) if (j.dedupeKey === dedupeKey) return j;   // idempotent enqueue
    const job = { id: 'j' + (++this.seq), payload, priority, state: 'ready', attempts: 0, maxAttempts, availableAt: this.now() + delayMs, leaseUntil: 0, dedupeKey, lastError: null, created: this.now() };
    this.jobs.set(job.id, job); this._ev('enqueued', job); return job;
  }
  _reap() { // jobs whose worker died (lease expired) become visible again
    const t = this.now();
    for (const j of this.jobs.values()) if (j.state === 'active' && j.leaseUntil <= t) { this._ev('lease-expired', j); this._fail(j, 'visibility timeout (worker presumed dead)'); }
  }
  // Take the highest-priority (lowest number) available job, FIFO within priority.
  reserve(worker = 'w') {
    this._reap(); const t = this.now(); let best = null;
    for (const j of this.jobs.values()) if (j.state === 'ready' && j.availableAt <= t && (!best || j.priority < best.priority || (j.priority === best.priority && j.created < best.created))) best = j;
    if (!best) return null;
    best.state = 'active'; best.attempts++; best.leaseUntil = t + this.visibilityMs; best.worker = worker; this._ev('reserved', best, worker); return best;
  }
  heartbeat(id) { const j = this.jobs.get(id); if (j?.state === 'active') j.leaseUntil = this.now() + this.visibilityMs; return !!j; }
  ack(id) { const j = this.jobs.get(id); if (!j || j.state !== 'active') return false; this.jobs.delete(id); this.done.add(id); this._ev('acked', j); return true; }
  nack(id, error = 'error') { const j = this.jobs.get(id); if (!j || j.state !== 'active') return false; this._fail(j, error); return true; }
  _fail(j, error) {
    j.lastError = String(error);
    if (j.attempts >= j.maxAttempts) { j.state = 'dead'; this.jobs.delete(j.id); this.dlq.push({ ...j, deadAt: this.now() }); this._ev('dead-lettered', j, j.lastError); return; }
    const delay = Math.floor(Math.min(this.backoffCap, this.backoffBase * 2 ** (j.attempts - 1)));
    j.state = 'ready'; j.availableAt = this.now() + delay; this._ev('retry-scheduled', j, `in ${delay}ms: ${j.lastError}`);
  }
  redrive(id) { // move a dead job back to the main queue with a fresh attempt budget
    const i = this.dlq.findIndex(j => j.id === id); if (i < 0) return null;
    const [j] = this.dlq.splice(i, 1); j.state = 'ready'; j.attempts = 0; j.availableAt = this.now(); this.jobs.set(j.id, j); this._ev('redriven', j); return j;
  }
  stats() { const s = { ready: 0, delayed: 0, active: 0, dead: this.dlq.length, done: this.done.size }; const t = this.now(); for (const j of this.jobs.values()) { if (j.state === 'active') s.active++; else if (j.availableAt > t) s.delayed++; else s.ready++; } return s; }
}

// Worker pool: pulls jobs, runs handler with bounded concurrency. Handler throws => nack.
export class Worker {
  constructor(queue, handler, { concurrency = 2, pollMs = 100, name = 'worker' } = {}) { Object.assign(this, { queue, handler, concurrency, pollMs, name }); this.running = 0; this.timer = null; }
  start() { this.timer = setInterval(() => this.tick(), this.pollMs); return this; }
  stop() { clearInterval(this.timer); }
  tick() {
    while (this.running < this.concurrency) {
      const job = this.queue.reserve(this.name); if (!job) return;
      this.running++;
      Promise.resolve().then(() => this.handler(job)).then(() => this.queue.ack(job.id), (e) => this.queue.nack(job.id, e?.message || e)).finally(() => { this.running--; });
    }
  }
}
