const fs = require('node:fs');
const path = require('node:path');

function parsePeers(peersEnv) {
  if (!peersEnv || !peersEnv.trim()) return [];

  return peersEnv.split(',').map((peer) => {
    const separator = peer.indexOf('=');
    if (separator <= 0 || separator === peer.length - 1) {
      throw new TypeError(`Invalid peer definition: ${peer}`);
    }

    return {
      id: peer.slice(0, separator).trim(),
      url: peer.slice(separator + 1).trim(),
    };
  });
}

function createReplicationManager({
  nodeId,
  peers = [],
  isLeader,
  store,
  dataDir = path.join(__dirname, '..', 'data'),
  checkpointMs = Number(process.env.CHECKPOINT_MS ?? 10000),
  timeoutMs = Number(process.env.REPLICATION_TIMEOUT_MS ?? 1000),
}) {
  const walPath = path.join(dataDir, `wal-${nodeId}.ndjson`);
  const checkpointPath = path.join(dataDir, `checkpoint-${nodeId}.json`);
  const temporaryCheckpointPath = `${checkpointPath}.tmp`;
  let diskQueue = Promise.resolve();
  let checkpointTimer = null;
  const walSessions = new Map();

  function enqueueDisk(operation) {
    const result = diskQueue.then(operation);
    diskQueue = result.catch(() => {});
    return result;
  }

  async function readFileIfPresent(filePath) {
    try {
      return await fs.promises.readFile(filePath, 'utf8');
    } catch (error) {
      if (error.code === 'ENOENT') return null;
      throw error;
    }
  }

  function appendWal(session) {
    return enqueueDisk(async () => {
      await fs.promises.mkdir(dataDir, { recursive: true });
      const record = JSON.stringify({ logged_at: new Date().toISOString(), session });
      await fs.promises.appendFile(walPath, `${record}\n`, 'utf8');
      walSessions.set(session.session_id, structuredClone(session));
    });
  }

  function saveCheckpoint() {
    return enqueueDisk(async () => {
      await fs.promises.mkdir(dataDir, { recursive: true });
      const sessions = store.all().map((session) => structuredClone(session));
      const checkpointSessions = new Map(sessions.map((session) => [session.session_id, session]));
      for (const session of walSessions.values()) {
        const current = checkpointSessions.get(session.session_id);
        if (!current || session.version > current.version) {
          checkpointSessions.set(session.session_id, structuredClone(session));
        }
      }
      await fs.promises.writeFile(
        temporaryCheckpointPath,
        JSON.stringify([...checkpointSessions.values()]),
        'utf8'
      );
      await fs.promises.rename(temporaryCheckpointPath, checkpointPath);
      await fs.promises.writeFile(walPath, '', 'utf8');
      walSessions.clear();
    });
  }

  function recover() {
    return enqueueDisk(async () => {
      let fromCheckpoint = 0;
      let fromWal = 0;
      const checkpoint = await readFileIfPresent(checkpointPath);

      if (checkpoint !== null) {
        const sessions = JSON.parse(checkpoint);
        if (!Array.isArray(sessions)) {
          throw new TypeError(`Invalid checkpoint format: ${checkpointPath}`);
        }
        for (const session of sessions) {
          if (store.applyReplica(session)) fromCheckpoint += 1;
        }
      }

      const wal = await readFileIfPresent(walPath);
      if (wal !== null) {
        for (const [index, line] of wal.split(/\r?\n/).entries()) {
          if (!line.trim()) continue;
          let record;
          try {
            record = JSON.parse(line);
          } catch (error) {
            throw new SyntaxError(`Invalid WAL record at line ${index + 1}: ${error.message}`);
          }
          if (!record || !record.session) {
            throw new TypeError(`Invalid WAL record at line ${index + 1}`);
          }
          if (store.applyReplica(record.session)) fromWal += 1;
        }
      }

      return { fromCheckpoint, fromWal };
    });
  }

  async function replicateToPeers(session) {
    return Promise.allSettled(peers.map(({ url }) =>
      fetch(new URL('/internal/replicate', url), {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ session }),
        signal: AbortSignal.timeout(timeoutMs),
      })
    ));
  }

  async function onCommit(session) {
    await appendWal(session);
    if (isLeader()) await replicateToPeers(session);
  }

  async function receiveReplica(session) {
    if (!store.applyReplica(session)) return false;
    await appendWal(session);
    return true;
  }

  function startCheckpoints() {
    if (checkpointTimer) return;
    checkpointTimer = setInterval(() => {
      saveCheckpoint().catch((error) => {
        console.error(`${nodeId} checkpoint failed:`, error);
      });
    }, checkpointMs);
    checkpointTimer.unref();
  }

  function stopCheckpoints() {
    if (!checkpointTimer) return;
    clearInterval(checkpointTimer);
    checkpointTimer = null;
  }

  return {
    appendWal,
    saveCheckpoint,
    recover,
    replicateToPeers,
    onCommit,
    receiveReplica,
    startCheckpoints,
    stopCheckpoints,
  };
}

module.exports = { createReplicationManager, parsePeers };
