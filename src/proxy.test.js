const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { parseNodes, pickBestLeader } = require('./proxy');

test('parseNodes interpreta corretamente a string de nós e URLs', () => {
  const map = parseNodes('node-1=http://localhost:3001, node-2=http://localhost:3002');
  assert.equal(map.size, 2);
  assert.equal(map.get('node-1'), 'http://localhost:3001');
  assert.equal(map.get('node-2'), 'http://localhost:3002');
});

test('pickBestLeader escolhe o maior mandato e desempata pela maior prioridade de ID', () => {
  const tiedTerm = [
    { id: 'node-2', term: 1 },
    { id: 'node-3', term: 1 },
  ];
  assert.equal(pickBestLeader(tiedTerm), 'node-3');

  const higherTermWins = [
    { id: 'node-3', term: 1 },
    { id: 'node-1', term: 2 },
  ];
  assert.equal(pickBestLeader(higherTermWins), 'node-1');
});

test('Proxy realiza failover automático quando o líder atual cai', async () => {
  // Simula node-2 como réplica promovida a líder
  const mockNode2 = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    if (req.url === '/internal/heartbeat') {
      res.end(JSON.stringify({ ok: true, node_id: 'node-2', is_leader: true, ready: true, term: 1 }));
    } else if (req.url === '/session') {
      res.end(JSON.stringify({ session_id: 'sess-teste-failover' }));
    }
  });

  await new Promise((resolve) => mockNode2.listen(0, resolve));
  const port2 = mockNode2.address().port;

  // Configura ambiente apontando node-1 para porta offline e node-2 para o mock ativo
  process.env.INITIAL_LEADER = 'node-1';
  process.env.NODES = `node-1=http://127.0.0.1:59999,node-2=http://127.0.0.1:${port2}`;

  // Recarrega módulo com as variáveis de ambiente do teste
  delete require.cache[require.resolve('./proxy')];
  const { app } = require('./proxy');

  const proxyServer = await new Promise((resolve) => {
    const s = app.listen(0, () => resolve(s));
  });
  const proxyPort = proxyServer.address().port;

  try {
    const response = await fetch(`http://127.0.0.1:${proxyPort}/session`, { method: 'POST' });
    const body = await response.json();

    assert.equal(response.status, 200);
    assert.equal(body.session_id, 'sess-teste-failover');
    assert.equal(body._proxy.served_by, 'node-2');
    assert.ok(body._proxy.attempts >= 2);
  }finally {
    proxyServer.closeAllConnections?.();
    mockNode2.closeAllConnections?.();
    proxyServer.close();
    mockNode2.close();
  }
});