function createElectionManager({ nodeId, peers = [], timeoutMs = 800 }) {
  const knownIds = new Set([nodeId, ...peers.map((peer) => peer.id)]);

  function getPriority(id) {
    return Number(id.split('-').pop());
  }

  function validTerm(term) {
    return Number.isSafeInteger(term) && term >= 0;
  }

  async function probe(peer) {
    try {
      const response = await fetch(new URL('/internal/heartbeat', peer.url), {
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (!response.ok) return null;
      const data = await response.json();
      if (data.ok !== true || data.node_id !== peer.id ||
          !data.ready || !validTerm(data.term)) return null;
      return { peer, data };
    } catch {
      return null;
    }
  }

  async function discover() {
    const nodes = (await Promise.all(peers.map(probe))).filter(Boolean);
    const leaders = nodes.filter(({ peer, data }) =>
      data.is_leader === true && data.leader_id === peer.id
    );
    leaders.sort((a, b) => b.data.term - a.data.term ||
      getPriority(b.peer.id) - getPriority(a.peer.id));
    return {
      nodes,
      leader: leaders[0] ?? null,
      maxTerm: Math.max(0, ...nodes.map(({ data }) => data.term)),
    };
  }

  async function electLeader(currentTerm) {
    console.log(`[Election] ${nodeId}: iniciando eleição`);
    const discovered = await discover();

    // Se já existe um líder com mandato válido, não cria outro.
    if (discovered.leader && discovered.leader.data.term >= currentTerm &&
        discovered.leader.data.term >= discovered.maxTerm) {
      console.log(`[Election] ${nodeId}: líder ativo encontrado: ${discovered.leader.peer.id}`);
      return { ...discovered, existingLeader: true };
    }

    const availableNodes = [nodeId, ...discovered.nodes.map(({ peer }) => peer.id)];
    availableNodes.sort((a, b) => getPriority(b) - getPriority(a));
    const winner = availableNodes[0];
    console.log(`[Election] ${nodeId}: nós disponíveis: ${availableNodes.join(', ')}`);
    console.log(`[Election] ${nodeId}: vencedor da eleição: ${winner}`);
    return { ...discovered, existingLeader: false, winner };
  }

  async function announceLeader(term) {
    const results = await Promise.allSettled(peers.map(async (peer) => {
      const response = await fetch(new URL('/internal/election', peer.url), {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ leader_id: nodeId, term }),
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      return peer.id;
    }));
    results.forEach((result, index) => {
      if (result.status === 'fulfilled') {
        console.log(`[Election] ${nodeId}: liderança anunciada a ${result.value}`);
      } else {
        console.warn(`[Election] ${nodeId}: não foi possível anunciar a ${peers[index].id}`);
      }
    });
  }

  function acceptAnnouncement(cluster, leaderId, term) {
    if (!knownIds.has(leaderId) || !validTerm(term)) return false;
    if (term < cluster.term) return false;
    if (term === cluster.term && cluster.leaderId && leaderId !== cluster.leaderId &&
        getPriority(leaderId) < getPriority(cluster.leaderId)) return false;
    cluster.leaderId = leaderId;
    cluster.term = term;
    return true;
  }

  return { discover, electLeader, announceLeader, acceptAnnouncement, validTerm, knownIds };
}

module.exports = { createElectionManager };
