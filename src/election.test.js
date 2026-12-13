const assert = require('node:assert/strict');
const test = require('node:test');
const { spawn } = require('node:child_process');
const net = require('node:net');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const { once } = require('node:events');
const { setTimeout: delay } = require('node:timers/promises');
const { createElectionManager } = require('./election.js');

test('anúncios antigos e IDs desconhecidos não alteram a liderança', () => {
  const election = createElectionManager({ nodeId: 'node-2', peers: [{ id: 'node-1' }, { id: 'node-3' }] });
  const cluster = { leaderId: 'node-3', term: 2 };
  assert.equal(election.acceptAnnouncement(cluster, 'node-1', 1), false);
  assert.equal(election.acceptAnnouncement(cluster, 'node-1', 2), false);
  assert.equal(election.acceptAnnouncement(cluster, 'node-9', 3), false);
  assert.equal(election.acceptAnnouncement(cluster, 'node-2', 3), true);
  assert.deepEqual(cluster, { leaderId: 'node-2', term: 3 });
});

async function allocatePorts() {
  const servers = Array.from({ length: 3 }, () => net.createServer());
  try {
    await Promise.all(servers.map(async (server) => {
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
    }));
    return servers.map((server) => server.address().port);
  } finally {
    await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
  }
}

test('failover, retorno do líder antigo, sincronização e nova eleição', { timeout: 45000 }, async () => {
  const dataDir = await fs.mkdtemp(path.join(os.tmpdir(), 'sd-election-'));
  const ports = await allocatePorts();
  const ids = ['node-1', 'node-2', 'node-3'];
  const urls = ports.map((port) => `http://127.0.0.1:${port}`);
  const children = new Map();
  const logs = [];

  async function request(i, route, options) {
    return fetch(`${urls[i]}${route}`, { ...options, signal: AbortSignal.timeout(1500) });
  }

  async function waitForLeader(i, id, isLeader) {
    const deadline = Date.now() + 12000;
    while (Date.now() < deadline) {
      try {
        const r = await request(i, '/internal/heartbeat');
        const state = await r.json();
        if (state.ready && state.leader_id === id && state.is_leader === isLeader) return state;
      } catch {}
      await delay(100);
    }
    throw new Error(`Liderança esperada não encontrada em ${ids[i]}: ${id}\n${logs.join('')}`);
  }

  async function start(i, expectedLeader, isLeader) {
    const child = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
      env: { ...process.env, NODE_ID: ids[i], PORT: String(ports[i]), LEADER_ID: 'node-1',
        PEERS: ids.map((id, j) => j === i ? null : `${id}=${urls[j]}`).filter(Boolean).join(','),
        DATA_DIR: dataDir, SESSION_TTL_MS: '1800000' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    children.set(i, child);
    child.stdout.on('data', (d) => logs.push(d.toString()));
    child.stderr.on('data', (d) => logs.push(d.toString()));
    await waitForLeader(i, expectedLeader, isLeader);
  }

  async function stop(i) {
    const child = children.get(i);
    if (!child) return;
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, 'exit');
      child.kill('SIGKILL');
      await exited;
    }
    children.delete(i);
  }

  try {
    await start(0, 'node-1', true);
    await start(1, 'node-1', false);
    await start(2, 'node-1', false);
    const created = await request(0, '/session', { method: 'POST' });
    assert.equal(created.status, 201);
    const { session_id } = await created.json();
    const add = (i, id, version, quantity) => request(i, '/cart/add', {
      method: 'POST', headers: { 'content-type': 'application/json', 'Session-ID': session_id, 'Request-ID': id },
      body: JSON.stringify({ product_id: 'book', quantity, version }),
    });
    const first = await add(0, 'req-1', 1, 2);
    assert.equal(first.status, 200);
    await stop(0);
    const elected = await waitForLeader(2, 'node-3', true);
    assert.equal(elected.term, 1);
    await waitForLeader(1, 'node-3', false);
    const cart = await request(2, '/cart', { headers: { 'Session-ID': session_id } });
    assert.equal(cart.status, 200);
    assert.deepEqual((await cart.json()).data.items, [{ product_id: 'book', quantity: 2 }]);
    const second = await add(2, 'req-2', 2, 3);
    assert.equal(second.status, 200);
    await start(0, 'node-3', false);
    const recovered = await (await request(0, '/internal/state')).json();
    assert.equal(recovered.sessions.find((s) => s.session_id === session_id).version, 3);
    assert.equal(recovered.sessions.find((s) => s.session_id === session_id).data.items[0].quantity, 5);
    assert.equal((await request(0, '/cart', { headers: { 'Session-ID': session_id } })).status, 503);
    await stop(2);
    const electedAgain = await waitForLeader(1, 'node-2', true);
    assert.equal(electedAgain.term, 2);
    await waitForLeader(0, 'node-2', false);
    await stop(1);
    await waitForLeader(0, 'node-1', true);
    const finalCart = await request(0, '/cart', { headers: { 'Session-ID': session_id } });
    assert.equal(finalCart.status, 200);
    assert.equal((await finalCart.json()).data.items[0].quantity, 5);
    await start(2, 'node-1', false);
  } finally {
    await Promise.all([...children.keys()].map(stop));
    await fs.rm(dataDir, { recursive: true, force: true });
  }
});
