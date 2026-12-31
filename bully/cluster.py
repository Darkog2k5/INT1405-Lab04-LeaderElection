"""ClusterSimulator: Orchestrates 5 real TCP socket BullyNodes for demos & tests."""

from pathlib import Path
import time
from typing import Dict, List, Optional

from .config import ClusterConfig
from .logger import TraceLogger
from .node import BullyNode, NodeState


class ClusterSimulator:
    """Manages a cluster of real TCP-socket BullyNodes on 127.0.0.1."""

    def __init__(
        self,
        config: Optional[ClusterConfig] = None,
        logger: Optional[TraceLogger] = None,
        heartbeat_stagger: Optional[Dict[int, float]] = None,
    ) -> None:
        self.config: ClusterConfig = config or ClusterConfig.create_default()
        self.logger: TraceLogger = logger or TraceLogger()
        self._heartbeat_stagger: Dict[int, float] = heartbeat_stagger or {}
        self.nodes: Dict[int, BullyNode] = {}

        initial_leader = self.config.highest_id
        for node_id in self.config.node_ids:
            self.nodes[node_id] = BullyNode(
                node_id=node_id,
                config=self.config,
                logger=self.logger,
                initial_leader_id=initial_leader,
                heartbeat_initial_delay=self._heartbeat_stagger.get(node_id, 0.0),
            )

    def start_all(self) -> None:
        """Start all 5 TCP socket servers with P5 as initial Active Leader."""
        for node_id in self.config.node_ids:
            self.nodes[node_id].start(initiate_election=False)

        endpoints = ", ".join(
            f"{addr.label}:{addr.port}" for addr in self.config.nodes.values()
        )
        self.logger.log(
            "SYSTEM",
            f"Cluster started ({endpoints}). Initial Leader: P{self.config.highest_id}.",
        )

    def stop_all(self) -> None:
        """Shut down every node cleanly and release all TCP ports."""
        for node_id in reversed(self.config.node_ids):
            self.nodes[node_id].stop()

    def crash_node(self, node_id: int) -> None:
        """Inject a crash failure on `node_id` by terminating its TCP socket server."""
        node = self.nodes[node_id]
        was_leader = node.is_leader
        node.crash()
        if was_leader:
            self.logger.log("SYSTEM", f"Active Leader {node.label} terminated.")
        else:
            self.logger.log("SYSTEM", f"Node {node.label} terminated.")

    def recover_node(self, node_id: int) -> None:
        """Restart a crashed node; per Bully Algorithm it starts a recovery election."""
        node = self.nodes[node_id]
        if node.is_alive:
            self.logger.log("SYSTEM", f"Node {node.label} is already running.")
            return
        self.logger.log("SYSTEM", f"Node {node.label} restarted (rejoining cluster).")
        node.start(initiate_election=True)

    def trigger_election(self, node_id: int) -> bool:
        """Manually trigger an election on `node_id`."""
        node = self.nodes[node_id]
        if not node.is_alive:
            return False
        self.logger.log("SYSTEM", f"Manual election triggered on {node.label}.")
        return node.start_election(reason="manual")

    def alive_nodes(self) -> List[BullyNode]:
        return [self.nodes[nid] for nid in self.config.node_ids if self.nodes[nid].is_alive]

    def wait_for_convergence(self, expected_leader: int, timeout: float = 8.0) -> bool:
        """Block until all alive nodes agree on `expected_leader` and are ACTIVE."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            alive = self.alive_nodes()
            if alive and all(
                n.leader_id == expected_leader and n.state == NodeState.ACTIVE
                for n in alive
            ):
                return True
            time.sleep(0.05)
        return False

    def cluster_status_lines(self) -> List[str]:
        """Return formatted status lines for every node in the cluster."""
        lines = []
        for nid in self.config.node_ids:
            n = self.nodes[nid]
            role = "CRASHED"
            if n.is_alive:
                role = "LEADER" if n.is_leader else "FOLLOWER"
            leader_str = f"P{n.leader_id}" if n.leader_id is not None else "None"
            lines.append(
                f"  {n.label} (127.0.0.1:{n.address.port}) | "
                f"State={n.state.value:<20} | Role={role:<8} | Leader={leader_str}"
            )
        return lines

    def election_message_summary(self) -> Dict[str, int]:
        """Aggregate ELECTION, OK, and COORDINATOR messages sent across all nodes."""
        totals = {"ELECTION": 0, "OK": 0, "COORDINATOR": 0}
        for n in self.nodes.values():
            sent = n.get_metrics()["sent"]
            for key in totals:
                totals[key] += sent.get(key, 0)
        totals["TOTAL_ELECTION_MSGS"] = sum(totals.values())
        return totals

    def reset_all_metrics(self) -> None:
        for n in self.nodes.values():
            n.reset_metrics()
