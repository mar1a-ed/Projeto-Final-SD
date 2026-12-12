const express = require('express');
const store = require('./src/store.js');

const NODE_ID = process.env.NODE_ID ?? 'node-1';
const PORT = Number(process.env.PORT ?? 3000);

const cluster = { leaderId: process.env.LEADER_ID ?? 'node-1' };

const app = express();
app.use(express.json());

function onlyLeader(req, res, next) {
  if (cluster.leaderId === NODE_ID) return next();
  res.status(503).json({ error: 'not_leader', leader_id: cluster.leaderId, node_id: NODE_ID });
}

function send(res, session, status = 200) {
  const { processed_requests, ...visible } = session;
  res.status(status).json({ ...visible, node_id: NODE_ID });
}

app.post('/session', onlyLeader, async (req, res) => {
  send(res, await store.create(NODE_ID), 201);
});

app.get('/cart', onlyLeader, (req, res) => {
  const session = store.get(req.get('Session-ID'));
  if (!session) throw new store.HttpError(404, 'session_not_found');
  send(res, session);
});

app.post('/cart/add', onlyLeader, async (req, res) => {
  const requestId = req.get('Request-ID');
  const { product_id, quantity, version } = req.body ?? {};
  if (!requestId || typeof product_id !== 'string' || !Number.isInteger(quantity) || quantity < 1) {
    throw new store.HttpError(400, 'invalid_request');
  }
  const options = { requestId, expectedVersion: version, leaderId: NODE_ID };
  const session = await store.mutate(req.get('Session-ID'), options, (data) => {
    const item = data.items.find((i) => i.product_id === product_id);
    if (item) item.quantity += quantity;
    else data.items.push({ product_id, quantity });
  });
  send(res, session);
});

app.use((err, req, res, next) => {
  const payload = err instanceof store.HttpError ? err.payload : { error: err.type ?? 'internal_error' };
  res.status(err.status ?? 500).json({ ...payload, node_id: NODE_ID });
});

if (require.main === module) {
  app.listen(PORT, () => console.log(`${NODE_ID} ouvindo na porta ${PORT}`));
}
module.exports = { app, cluster };
