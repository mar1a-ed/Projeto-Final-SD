function createHeartbeatManager({
  nodeId,
  peers = [],
  cluster,
  intervalMs = 1000,
  timeoutMs = 800,
  maxFailures = 3,
  onLeaderFailure,
  onLeaderCheck,
}) {
  let heartbeatTimer = null;
  let checking = false;
  let consecutiveFailures = 0;
  let monitoredLeaderId = cluster.leaderId;
  let monitoredTerm = cluster.term;

  async function checkLeader() {
    if (checking || !cluster.ready) return;

    if (
      monitoredLeaderId !== cluster.leaderId ||
      monitoredTerm !== cluster.term
    ) {
      monitoredLeaderId = cluster.leaderId;
      monitoredTerm = cluster.term;
      consecutiveFailures = 0;
    }
    if (cluster.leaderId === nodeId) {
      checking = true;

      try {
        await onLeaderCheck?.();
      } catch (error) {
        console.warn(
          `[Election] ${nodeId}: falha na reconciliação: ${error.message}`,
        );
      } finally {
        checking = false;
      }

      return;
    }

    const leaderId = cluster.leaderId;
    const term = cluster.term;
    const leader = peers.find((peer) => peer.id === leaderId);
    checking = true;

    try {
      if (!leader) throw new Error("Líder ainda não identificado");
      const response = await fetch(new URL("/internal/heartbeat", leader.url), {
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const data = await response.json();
      if (
        data.ok !== true ||
        data.node_id !== leader.id ||
        !data.is_leader ||
        !data.ready ||
        data.term !== term
      ) {
        throw new Error("Líder inválido ou mandato diferente");
      }
      if (cluster.leaderId !== leaderId || cluster.term !== term) return;
      if (consecutiveFailures > 0) {
        console.log(
          `[Heartbeat] ${nodeId}: comunicação com ${leaderId} restabelecida`,
        );
      }
      consecutiveFailures = 0;
    } catch (error) {
      if (cluster.leaderId !== leaderId || cluster.term !== term) return;
      consecutiveFailures++;
      console.warn(
        `[Heartbeat] ${nodeId}: falha ao consultar ${leaderId ?? "líder desconhecido"} (${consecutiveFailures}/${maxFailures})`,
      );
      if (consecutiveFailures >= maxFailures) {
        console.warn(
          `[Failover] ${nodeId}: líder ${leaderId ?? "desconhecido"} considerado indisponível!`,
        );
        try {
          await onLeaderFailure(leaderId, term);
        } catch (electionError) {
          console.error(
            `[Election] ${nodeId}: erro durante eleição`,
            electionError,
          );
        }
        consecutiveFailures = 0;
      }
    } finally {
      checking = false;
    }
  }

  function start() {
    if (!heartbeatTimer) heartbeatTimer = setInterval(checkLeader, intervalMs);
  }

  function stop() {
    if (!heartbeatTimer) return;
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }

  return { start, stop, checkLeader };
}

module.exports = { createHeartbeatManager };
