const express = require('express');
const store = require('./src/store.js');
const { createReplicationManager, parsePeers } = require('./src/replication.js');
const { createHeartbeatManager } = require('./src/heartbeat.js');
const { createElectionManager } = require('./src/election.js');

const NODE_ID = process.env.NODE_ID ?? 'node-1';
const PORT = Number(process.env.PORT ?? 3000);


const INITIAL_LEADER = process.env.LEADER_ID ?? 'node-1';

const peers = parsePeers(process.env.PEERS).filter(
  (peer) => peer.id !== NODE_ID
);

const cluster = {
  leaderId: INITIAL_LEADER,
  term: 0,
  ready: false
};


const replication = createReplicationManager({
  nodeId: NODE_ID,
  peers,
  dataDir: process.env.DATA_DIR,
  isLeader: () => cluster.ready && cluster.leaderId === NODE_ID,
  store,
});

store.hooks.onCommit = replication.onCommit;

const election = createElectionManager({ nodeId: NODE_ID, peers });

async function syncFromPeer(peer) {
  const response = await fetch(new URL('/internal/state', peer.url), {
    signal: AbortSignal.timeout(3000),
  });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  const data = await response.json();
  if (data.node_id !== peer.id || !Array.isArray(data.sessions)) {
    throw new Error('Estado remoto inválido');
  }
  let applied = 0;
  for (const session of data.sessions) {
    if (Date.parse(session.expires_at) <= Date.now()) continue;
    if (await replication.receiveReplica(session)) applied++;
  }
  console.log(`[Recovery] ${NODE_ID}: ${applied} sessão(ões) atualizada(s) de ${peer.id}`);
}

async function onLeaderFailure(failedLeaderId, failedTerm) {
  const result = await election.electLeader(failedTerm);
  const unchanged = () => cluster.leaderId === failedLeaderId && cluster.term === failedTerm;
  if (!unchanged()) return;

  if (result.existingLeader) {
    await syncFromPeer(result.leader.peer);
    if (!unchanged()) return;
    election.acceptAnnouncement(cluster, result.leader.peer.id, result.leader.data.term);
    console.log(`[Failover] ${NODE_ID}: líder reconhecido: ${cluster.leaderId}`);
    return;
  }

  if (result.winner !== NODE_ID) {
    console.log(`[Election] ${NODE_ID}: aguardando anúncio de ${result.winner}`);
    return;
  }

  for (const { peer } of result.nodes) {
    try {
      await syncFromPeer(peer);
    } catch (error) {
      console.warn(`[Recovery] ${NODE_ID}: falha ao sincronizar ${peer.id}: ${error.message}`);
    }
  }
  if (!unchanged()) return;
  cluster.term = Math.max(failedTerm, result.maxTerm) + 1;
  cluster.leaderId = NODE_ID;
  console.log(`[Failover] ${NODE_ID}: assumi a liderança do cluster! (mandato ${cluster.term})`);
  await election.announceLeader(cluster.term);
}
async function reconcileLeadership() {
  const term = cluster.term;
  const discovered = await election.discover();
  const other = discovered.leader;
  if (cluster.leaderId !== NODE_ID || cluster.term !== term || !other) return;

  if (!election.acceptAnnouncement(cluster, other.peer.id, other.data.term)) return;

  console.warn(`[Election] ${NODE_ID}: liderança concorrente detectada; reconheci ${cluster.leaderId} (mandato ${cluster.term})`);
  await syncFromPeer(other.peer);
}

const heartbeat = createHeartbeatManager({ nodeId: NODE_ID, peers, cluster, onLeaderFailure, onLeaderCheck: reconcileLeadership, });

async function initializeLeadership() {
  const discovered = await election.discover();
  const leader = discovered.leader;
  if (leader && leader.data.term >= discovered.maxTerm && leader.data.term >= cluster.term) {
    await syncFromPeer(leader.peer);
    election.acceptAnnouncement(cluster, leader.peer.id, leader.data.term);
  } else if (cluster.term === 0 && discovered.maxTerm === 0 && NODE_ID === INITIAL_LEADER) {
    cluster.leaderId = NODE_ID;
  } else if (cluster.term === 0 || discovered.maxTerm > cluster.term) {
    cluster.term = Math.max(cluster.term, discovered.maxTerm);
    cluster.leaderId = null;
  }
  cluster.ready = true;
  console.log(`[Cluster] ${NODE_ID}: líder atual: ${cluster.leaderId ?? 'desconhecido'} (mandato ${cluster.term})`);
}



const app = express();
app.use(express.json());

function onlyLeader(req, res, next) {
   if (cluster.ready && cluster.leaderId === NODE_ID) return next();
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

app.post('/internal/replicate', async (req, res) => {
  const { session } = req.body ?? {};
  if (
    !session ||
    typeof session !== 'object' ||
    typeof session.session_id !== 'string' ||
    !session.session_id ||
    !Number.isFinite(session.version)
  ) {
    return res.status(400).json({ error: 'invalid_replica', node_id: NODE_ID });
  }

  const applied = await replication.receiveReplica(session);
  res.json({ ok: true, applied, node_id: NODE_ID });
});


app.get('/internal/heartbeat', (req, res) => {
  res.set('Cache-Control', 'no-store');

  res.json({
    ok: true,
    node_id: NODE_ID,
    leader_id: cluster.leaderId,
    is_leader: cluster.ready && cluster.leaderId === NODE_ID,
    term: cluster.term,
    ready: cluster.ready,
  });
});


app.post('/internal/election', (req, res) => {
  const { leader_id, term } = req.body ?? {};

  if (
    !election.knownIds.has(leader_id) ||
    !election.validTerm(term)
  ) {
    return res.status(400).json({
      error: 'invalid_election',
      node_id: NODE_ID
    });
  }

  const oldLeader = cluster.leaderId;
  const oldTerm = cluster.term;

  if (!election.acceptAnnouncement(cluster, leader_id, term)) {
    return res.status(409).json({
      error: 'stale_election',
      leader_id: cluster.leaderId,
      term: cluster.term
    });
  }

  if (
    oldLeader !== cluster.leaderId ||
    oldTerm !== cluster.term
  ) {
    console.log(
      `[Election] ${NODE_ID}: novo líder é ${leader_id} (mandato ${term})`
    );
  }

  res.json({
    ok: true,
    node_id: NODE_ID,
    leader_id: cluster.leaderId,
    term: cluster.term
  });
});



app.get('/internal/state', (req, res) => {
  res.set('Cache-Control', 'no-store');

  res.json({
    node_id: NODE_ID,
    leader_id: cluster.leaderId,
    term: cluster.term,
    ready: cluster.ready,
    sessions: store.all(),
  });
});


app.use((err, req, res, next) => {
  const payload = err instanceof store.HttpError ? err.payload : { error: err.type ?? 'internal_error' };
  res.status(err.status ?? 500).json({ ...payload, node_id: NODE_ID });
});


async function start() {
  const recovered = await replication.recover();

  replication.startCheckpoints();

  console.log(
    `${NODE_ID} recuperou ${recovered.fromCheckpoint} sessão(ões) do checkpoint e ${recovered.fromWal} do WAL`
  );

  const server = app.listen(PORT);

  await new Promise((resolve, reject) => {
    server.once('listening', resolve);
    server.once('error', reject);
  });

  try {
    await initializeLeadership();

  } catch (error) {
    cluster.ready = false;

    server.close();
    replication.stopCheckpoints();

    throw error;
  }

  console.log(`${NODE_ID} ouvindo na porta ${PORT}`);

  heartbeat.start();

  server.on('close', () => {
    heartbeat.stop();
    replication.stopCheckpoints();
  });

  return server;
}


if (require.main === module) {
  start().catch((error) => {
    console.error(`${NODE_ID} startup failed:`, error);
    process.exitCode = 1;
  });
}
module.exports = { app, cluster, replication };
