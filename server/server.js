// HTTP API around the queue + an in-process worker. Run: node server/server.js
import http from 'node:http';
import { JobQueue, Worker } from '../docs/queue.js';
const q = new JobQueue({ maxAttempts: 3, backoffBase: 1000 });
new Worker(q, async (job) => { await new Promise(r => setTimeout(r, 200)); if (job.payload?.fail) throw new Error('simulated failure'); }, { concurrency: 3 }).start();
const send = (res, c, o) => { res.writeHead(c, { 'content-type': 'application/json', 'access-control-allow-origin': '*' }); res.end(JSON.stringify(o)); };
http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (req.method === 'GET' && u.pathname === '/stats') return send(res, 200, q.stats());
  if (req.method === 'GET' && u.pathname === '/dlq') return send(res, 200, q.dlq);
  if (req.method === 'GET' && u.pathname === '/health') return send(res, 200, { ok: true });
  if (req.method === 'POST' && u.pathname === '/jobs') { let d = ''; req.on('data', c => d += c); req.on('end', () => { try { send(res, 201, q.enqueue(JSON.parse(d || '{}'))); } catch { send(res, 400, { error: 'bad json' }); } }); return; }
  if (req.method === 'POST' && u.pathname.startsWith('/dlq/') && u.pathname.endsWith('/redrive')) return send(res, 200, q.redrive(u.pathname.split('/')[2]) || { error: 'not found' });
  send(res, 404, { error: 'not found' });
}).listen(process.env.PORT || 3000, () => console.log('queue api on :' + (process.env.PORT || 3000)));
