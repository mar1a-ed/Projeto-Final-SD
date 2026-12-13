const express = require('express');
const crypto = require('crypto');

const PROXY_PORT = Number(process.env.PROXY_PORT ?? 8080);

// Formato esperado: node-1=http://localhost:3001,node-2=http://localhost:3002,node-3=http://localhost:3003
function parseNodes(raw) {
  const defaultNodes = 'node-1=http://localhost:3001,node-2=http://localhost:3002,node-3=http://localhost:3003';
  const entries = (raw || defaultNodes).split(',').map((s) => s.trim()).filter(Boolean);
  const map = new Map();
  for (const entry of entries) {
    const [id, url] = entry.split('=');
    if (id && url) map.set(id.trim(), url.trim());
  }
  return map;
}

const nodes = parseNodes(process.env.NODES);
let currentLeaderId = process.env.INITIAL_LEADER || 'node-1';

function getNodePriority(id) {
  const num = Number(String(id).split('-').pop());
  return Number.isFinite(num) ? num : 0;
}

function pickBestLeader(candidates) {
  if (!candidates.length) return null;
  candidates.sort((a, b) => {
    const termDiff = (b.term ?? 0) - (a.term ?? 0);
    if (termDiff !== 0) return termDiff;
    return getNodePriority(b.id) - getNodePriority(a.id);
  });
  return candidates[0].id;
}

async function discoverLeader() {
  const activeLeaders = [];
  let hintedLeader = null;

  await Promise.all(
    Array.from(nodes.entries()).map(async ([id, url]) => {
      try {
        const res = await fetch(`${url}/internal/heartbeat`, { signal: AbortSignal.timeout(1000) });
        if (!res.ok) return;
        const data = await res.json();
        if (data.is_leader && data.ready) {
          activeLeaders.push({ id: data.node_id || id, term: data.term ?? 0 });
        } else if (data.leader_id && nodes.has(data.leader_id)) {
          hintedLeader = data.leader_id;
        }
      } catch (_) {
        // Nó offline, continua procurando
      }
    })
  );

  const chosen = pickBestLeader(activeLeaders);
  if (chosen) {
    currentLeaderId = chosen;
  } else if (hintedLeader) {
    currentLeaderId = hintedLeader;
  }
  return currentLeaderId;
}

async function forwardWithFailover(method, path, headers, body, maxAttempts = 6) {
  let lastError = null;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    if (!currentLeaderId || !nodes.has(currentLeaderId)) {
      await discoverLeader();
    }

    const targetId = currentLeaderId;
    const targetUrl = nodes.get(targetId);

    try {
      const response = await fetch(`${targetUrl}${path}`, {
        method,
        headers: {
          'Content-Type': 'application/json',
          ...(headers['session-id'] ? { 'Session-ID': headers['session-id'] } : {}),
          ...(headers['request-id'] ? { 'Request-ID': headers['request-id'] } : {}),
        },
        body: body && Object.keys(body).length > 0 ? JSON.stringify(body) : undefined,
        signal: AbortSignal.timeout(2500),
      });

      const data = await response.json().catch(() => ({}));

      // Se o nó respondeu que não é o líder (503), atualiza e tenta novamente
      if (response.status === 503 && data.error === 'not_leader') {
        console.log(`[Proxy] ${targetId} não é líder. Novo líder indicado: ${data.leader_id ?? 'eleição em andamento'}`);
        currentLeaderId = data.leader_id && nodes.has(data.leader_id) ? data.leader_id : null;
        await new Promise((r) => setTimeout(r, 600));
        continue;
      }

      return { status: response.status, data, servedBy: targetId, attempts: attempt };
    } catch (err) {
      lastError = err;
      console.warn(`[Proxy] Falha ao contactar ${targetId} (${err.message}). Aguardando failover...`);
      currentLeaderId = null;
      await new Promise((r) => setTimeout(r, 900));
      await discoverLeader();
    }
  }

  throw new Error(`Cluster indisponível após ${maxAttempts} tentativas: ${lastError?.message ?? 'sem líder'}`);
}

const app = express();
app.use(express.json());
app.use(express.static('.'));

// Endpoint de status do cluster para a interface visual
app.get('/proxy/cluster-status', async (req, res) => {
  const activeLeaders = [];

  const statuses = await Promise.all(
    Array.from(nodes.entries()).map(async ([id, url]) => {
      try {
        const r = await fetch(`${url}/internal/heartbeat`, { signal: AbortSignal.timeout(800) });
        const data = await r.json();
        if (data.is_leader && data.ready) {
          activeLeaders.push({ id: data.node_id || id, term: data.term ?? 0 });
        }
        return { id, url, online: true, ...data };
      } catch {
        return { id, url, online: false, is_leader: false };
      }
    })
  );

  const chosen = pickBestLeader(activeLeaders);
  if (chosen) currentLeaderId = chosen;

  res.json({ proxy_leader: currentLeaderId, nodes: statuses });
});

// Proxy transparente para as rotas do cliente
app.all(['/session', '/cart', '/cart/add'], async (req, res) => {
  // Garante Request-ID único se o cliente não enviar, preservando idempotência nos retries
  if (req.method === 'POST' && req.path === '/cart/add' && !req.headers['request-id']) {
    req.headers['request-id'] = `req-${crypto.randomUUID().slice(0, 8)}`;
  }

  try {
    const result = await forwardWithFailover(req.method, req.path, req.headers, req.body);
    res.set('X-Served-By', result.servedBy);
    res.set('X-Attempts', String(result.attempts));
    res.status(result.status).json({
      ...result.data,
      _proxy: { served_by: result.servedBy, attempts: result.attempts },
    });
  } catch (err) {
    res.status(502).json({ error: 'cluster_unavailable', message: err.message });
  }
});

if (require.main === module) {
  app.listen(PROXY_PORT, async () => {
    await discoverLeader();
    console.log(`[Proxy] Gateway ativo em http://localhost:${PROXY_PORT} (líder inicial: ${currentLeaderId})`);
  });
}

module.exports = {
  app,
  parseNodes,
  getNodePriority,
  pickBestLeader,
  discoverLeader,
  forwardWithFailover,
};