// HTTP API around the queue + an in-process worker. Run: node server/server.js
import http from 'node:http';
import { JobQueue, Worker } from '../docs/queue.js';
const q = new JobQueue({ maxAttempts: 3, visibilityMs: 4000, backoffBase: 500 });
new Worker(q, async (job) => { const p = job.payload || {}; await new Promise(r => setTimeout(r, 500 + Math.random() * 700));
  if (p.fail || p.kind === 'bad') throw new Error('permanent failure (e.g. 422 from upstream)');
  if (p.kind === 'flaky' && job.attempts < 2) throw new Error('transient failure (e.g. timeout)');
  if (p.kind === 'crash' && job.attempts < 2) await new Promise(() => {}); /* never settles: simulates a dead worker */ }, { concurrency: 2, pollMs: 100 }).start();
const send = (res, c, o) => { res.writeHead(c, { 'content-type': 'application/json', 'access-control-allow-origin': '*', 'access-control-allow-headers': '*', 'access-control-allow-methods': 'GET,POST,OPTIONS' }); res.end(JSON.stringify(o)); };
http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'OPTIONS') return send(res, 204, {});
  if (req.method === 'GET' && u.pathname === '/jobs') { q._reap(); const t = q.now(); return send(res, 200, { now: t, jobs: [...q.jobs.values()].slice(0, 12).map(j => ({ id: j.id, kind: j.payload?.kind, state: j.state === 'ready' && j.availableAt > t ? 'backoff' : j.state, attempts: j.attempts, maxAttempts: j.maxAttempts, retryInMs: j.state === 'ready' && j.availableAt > t ? j.availableAt - t : 0, lastError: j.lastError || '' })) }); }
  if (req.method === 'GET' && u.pathname === '/log') return send(res, 200, q.log.slice(-40).reverse());
  if (req.method === 'GET' && u.pathname === '/stats') return send(res, 200, q.stats());
  if (req.method === 'GET' && u.pathname === '/dlq') return send(res, 200, q.dlq);
  if (req.method === 'GET' && u.pathname === '/health') return send(res, 200, { ok: true });
  if (req.method === 'POST' && u.pathname === '/jobs') { let d = ''; req.on('data', c => { d += c; if (d.length > 5000) req.destroy(); }); req.on('end', () => { try { if (q.jobs.size >= 300) return send(res, 429, { error: 'queue full (public demo)' }); send(res, 201, q.enqueue(JSON.parse(d || '{}'))); } catch { send(res, 400, { error: 'bad json' }); } }); return; }
  if (req.method === 'POST' && u.pathname.startsWith('/dlq/') && u.pathname.endsWith('/redrive')) { const id = u.pathname.split('/')[2]; const j = q.dlq.find(x => x.id === id); if (j && j.payload) j.payload.kind = 'good'; return send(res, 200, q.redrive(id) || { error: 'not found' }); }
  send(res, 404, { error: 'not found' });
}).listen(process.env.PORT || 3000, () => console.log('queue api on :' + (process.env.PORT || 3000)));
