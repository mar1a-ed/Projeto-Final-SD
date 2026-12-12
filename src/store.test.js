process.env.SESSION_TTL_MS = '500';
const test = require('node:test');
const assert = require('node:assert');
const store = require('./src/store.js');

const add = (id, requestId, expectedVersion) =>
  store.mutate(id, { requestId, expectedVersion, leaderId: 'node-1' }, (d) => d.items.push(requestId));

test('versão, concorrência, idempotência e TTL', async() =>{
  // aqui ta simulando a demora da replicação
  store.hooks.onCommit = () => new Promise((r) => setTimeout(r, 5));
  const { session_id: id } = await store.create('node-1');

  await Promise.all(Array.from({ length: 20 }, (_, i) => add(id, `req-${i}`)));
  assert.strictEqual(store.get(id).data.items.length, 20);
  assert.strictEqual(store.get(id).version, 21);

  await add(id, 'req-19', 20); //aqui com é um reenvio, não duplica
  assert.strictEqual(store.get(id).version, 21);

  await assert.rejects(add(id, 'req-novo', 2), {
        status: 409 
    });

  await new Promise((r) => setTimeout(r, 600));
  assert.strictEqual(store.get(id), null);
});