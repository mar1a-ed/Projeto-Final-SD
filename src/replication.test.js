const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const express = require('express');
const store = require('./store.js');
const { createReplicationManager, parsePeers } = require('./replication.js');

function createMemoryStore() {
  const sessions = new Map();
  return {
    all: () => [...sessions.values()],
    applyReplica(session) {
      if (Date.parse(session.expires_at) <= Date.now()) {
        sessions.delete(session.session_id);
        return false;
      }
      const current = sessions.get(session.session_id);
      if (current && session.version <= current.version) return false;
      sessions.set(session.session_id, structuredClone(session));
      return true;
    },
    get: (sessionId) => sessions.get(sessionId) ?? null,
  };
}

test('checkpoint e WAL recuperam o estado completo após perda da RAM', async () => {
  const dataDir = await fs.mkdtemp(path.join(os.tmpdir(), 'replication-recovery-'));
  const previousHook = store.hooks.onCommit;
  const manager = createReplicationManager({
    nodeId: 'recovery-test',
    peers: [],
    isLeader: () => false,
    store,
    dataDir,
  });

  try {
    store.hooks.onCommit = manager.onCommit;
    const created = await store.create('recovery-test');
    await manager.saveCheckpoint();
    const updated = await store.mutate(
      created.session_id,
      { requestId: 'after-checkpoint', leaderId: 'recovery-test' },
      (data) => data.items.push({ product_id: 'book', quantity: 2 })
    );

    const recoveredStore = createMemoryStore();
    const recoveryManager = createReplicationManager({
      nodeId: 'recovery-test',
      peers: [],
      isLeader: () => false,
      store: recoveredStore,
      dataDir,
    });
    const result = await recoveryManager.recover();
    const recovered = recoveredStore.get(created.session_id);

    assert.deepEqual(result, { fromCheckpoint: 1, fromWal: 1 });
    assert.equal(recovered.version, updated.version);
    assert.deepEqual(recovered.data.items, [{ product_id: 'book', quantity: 2 }]);
  } finally {
    store.hooks.onCommit = previousHook;
    await fs.rm(dataDir, { recursive: true, force: true });
  }
});

test('replicação HTTP aplica atualizações e rejeita versões atrasadas', async () => {
  const dataDir = await fs.mkdtemp(path.join(os.tmpdir(), 'replication-http-'));
  const previousHook = store.hooks.onCommit;
  const replicaStore = createMemoryStore();
  const replica = createReplicationManager({
    nodeId: 'replica-test',
    peers: [],
    isLeader: () => false,
    store: replicaStore,
    dataDir,
  });
  const app = express();
  app.use(express.json());
  app.post('/internal/replicate', async (req, res) => {
    const applied = await replica.receiveReplica(req.body.session);
    res.json({ ok: true, applied });
  });
  const server = app.listen(0, '127.0.0.1');

  try {
    await new Promise((resolve, reject) => {
      server.once('listening', resolve);
      server.once('error', reject);
    });
    const address = server.address();
    const leader = createReplicationManager({
      nodeId: 'leader-test',
      peers: [{ id: 'replica-test', url: `http://127.0.0.1:${address.port}` }],
      isLeader: () => true,
      store,
      dataDir,
    });
    store.hooks.onCommit = leader.onCommit;
    const created = await store.create('leader-test');
    const updated = await store.mutate(
      created.session_id,
      { requestId: 'replicated-update', leaderId: 'leader-test' },
      (data) => data.items.push({ product_id: 'pen', quantity: 3 })
    );

    assert.deepEqual(replicaStore.get(created.session_id), updated);
    const response = await fetch(`http://127.0.0.1:${address.port}/internal/replicate`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ session: { ...created, version: updated.version } }),
    });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { ok: true, applied: false });
  } finally {
    store.hooks.onCommit = previousHook;
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await fs.rm(dataDir, { recursive: true, force: true });
  }
});

test('parsePeers transforma a configuração em pares id/url', () => {
  assert.deepEqual(parsePeers('node-2=http://node-2:3000,node-3=http://node-3:3000'), [
    { id: 'node-2', url: 'http://node-2:3000' },
    { id: 'node-3', url: 'http://node-3:3000' },
  ]);
  assert.deepEqual(parsePeers(''), []);
});
