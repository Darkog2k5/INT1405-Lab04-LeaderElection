"""Cluster topology and timing configuration for the Bully Algorithm simulator."""

from dataclasses import dataclass, field
from typing import Dict


@dataclass(frozen=True)
class NodeAddress:
    """Network endpoint for a single node in the cluster."""

    node_id: int
    host: str = "127.0.0.1"
    port: int = 5000

    @property
    def label(self) -> str:
        return f"P{self.node_id}"


@dataclass(frozen=True)
class ClusterConfig:
    """Configuration for the 5-node Bully cluster and protocol timers."""

    nodes: Dict[int, NodeAddress] = field(default_factory=dict)
    heartbeat_interval: float = 0.8        # Seconds between leader heartbeats
    heartbeat_timeout: float = 0.45        # Socket timeout for a single heartbeat ping
    max_missed_heartbeats: int = 2         # Consecutive failures before declaring leader dead
    election_timeout: float = 0.6          # T_ok: wait for OK from higher-ID nodes
    coordinator_timeout: float = 1.5       # T_coord: wait for COORDINATOR after receiving OK
    socket_timeout: float = 0.4            # TCP connect/read timeout for control messages

    @classmethod
    def create_default(
        cls,
        num_nodes: int = 5,
        host: str = "127.0.0.1",
        base_port: int = 5001,
        heartbeat_interval: float = 0.8,
        heartbeat_timeout: float = 0.45,
        max_missed_heartbeats: int = 2,
        election_timeout: float = 0.6,
        coordinator_timeout: float = 1.5,
        socket_timeout: float = 0.4,
    ) -> "ClusterConfig":
        """Build a cluster configuration with sequential IDs 1..N."""
        nodes = {
            i: NodeAddress(node_id=i, host=host, port=base_port + (i - 1))
            for i in range(1, num_nodes + 1)
        }
        return cls(
            nodes=nodes,
            heartbeat_interval=heartbeat_interval,
            heartbeat_timeout=heartbeat_timeout,
            max_missed_heartbeats=max_missed_heartbeats,
            election_timeout=election_timeout,
            coordinator_timeout=coordinator_timeout,
            socket_timeout=socket_timeout,
        )

    @property
    def node_ids(self) -> list[int]:
        return sorted(self.nodes.keys())

    @property
    def highest_id(self) -> int:
        return max(self.nodes.keys())


DEFAULT_CLUSTER_CONFIG = ClusterConfig.create_default()
