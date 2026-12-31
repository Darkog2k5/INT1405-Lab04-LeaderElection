"""Unit & Integration Tests for the Bully Algorithm TCP Socket Simulator."""

from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest

from bully import (
    ClusterConfig,
    ClusterSimulator,
    Message,
    MessageType,
    NodeState,
    TraceLogger,
)
from bully.protocol import recv_message, send_message


class TestProtocolFraming(unittest.TestCase):
    """Verify length-prefixed JSON TCP framing."""

    def test_encode_decode_roundtrip(self) -> None:
        original = Message(
            msg_type=MessageType.ELECTION,
            sender_id=2,
            payload={"epoch": 3},
        )
        raw = original.encode()
        # Strip 4-byte header
        decoded = Message.decode(raw[4:])
        self.assertEqual(decoded.msg_type, MessageType.ELECTION)
        self.assertEqual(decoded.sender_id, 2)
        self.assertEqual(decoded.payload, {"epoch": 3})

    def test_tcp_loopback_send_recv(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.bind(("127.0.0.1", 0))
        port = server.getsockname()[1]
        server.listen(1)

        received = []

        def _accept():
            conn, _ = server.accept()
            with conn:
                received.append(recv_message(conn))
            server.close()

        t = threading.Thread(target=_accept, daemon=True)
        t.start()

        with socket.create_connection(("127.0.0.1", port), timeout=1.0) as client:
            send_message(
                client,
                Message(MessageType.COORDINATOR, sender_id=4, payload={"leader_id": 4}),
            )

        t.join(timeout=1.5)
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0].msg_type, MessageType.COORDINATOR)
        self.assertEqual(received[0].sender_id, 4)
        self.assertEqual(received[0].payload["leader_id"], 4)


class TestBullyCluster(unittest.TestCase):
    """End-to-end TCP socket cluster tests for Bully Algorithm."""

    _next_base_port = 5201

    @classmethod
    def _allocate_base_port(cls) -> int:
        port = cls._next_base_port
        cls._next_base_port += 10
        return port

    def _make_config(self) -> ClusterConfig:
        return ClusterConfig.create_default(
            num_nodes=5,
            base_port=self._allocate_base_port(),
            heartbeat_interval=0.25,
            heartbeat_timeout=0.15,
            max_missed_heartbeats=2,
            election_timeout=0.30,
            coordinator_timeout=0.80,
            socket_timeout=0.20,
        )

    def test_initial_cluster_health_and_leader(self) -> None:
        cfg = self._make_config()
        logger = TraceLogger(echo_console=False)
        sim = ClusterSimulator(config=cfg, logger=logger)
        try:
            sim.start_all()
            time.sleep(0.4)
            for nid, node in sim.nodes.items():
                self.assertTrue(node.is_alive)
                self.assertEqual(node.state, NodeState.ACTIVE)
                self.assertEqual(node.leader_id, 5)
            self.assertTrue(sim.nodes[5].is_leader)
            self.assertFalse(sim.nodes[4].is_leader)
        finally:
            sim.stop_all()

    def test_automated_p5_crash_elects_p4_and_writes_trace(self) -> None:
        cfg = self._make_config()
        with tempfile.TemporaryDirectory() as tmpdir:
            log_file = Path(tmpdir) / "election_trace.log"
            logger = TraceLogger(log_file=log_file, echo_console=False, reset_file=True)
            stagger = {1: 0.15, 2: 0.0, 3: 0.12, 4: 0.20, 5: 0.0}
            sim = ClusterSimulator(config=cfg, logger=logger, heartbeat_stagger=stagger)
            try:
                sim.start_all()
                time.sleep(0.35)
                sim.crash_node(5)

                converged = sim.wait_for_convergence(expected_leader=4, timeout=5.0)
                self.assertTrue(converged, "Alive nodes failed to converge on P4")
                self.assertFalse(sim.nodes[5].is_alive)
                self.assertTrue(sim.nodes[4].is_leader)
                for nid in (1, 2, 3, 4):
                    self.assertEqual(sim.nodes[nid].leader_id, 4)

                trace_text = log_file.read_text(encoding="utf-8")
                self.assertIn("Active Leader P5 terminated.", trace_text)
                self.assertIn("Timeout detected! Initiating Election...", trace_text)
                self.assertIn("Send ELECTION ->", trace_text)
                self.assertIn("Reply OK", trace_text)
                self.assertIn("NEW LEADER!", trace_text)
                self.assertIn("Broadcast COORDINATOR victory to P1, P2, P3", trace_text)
            finally:
                sim.stop_all()

    def test_old_leader_p5_recovery_reclaims_leadership(self) -> None:
        cfg = self._make_config()
        logger = TraceLogger(echo_console=False)
        sim = ClusterSimulator(config=cfg, logger=logger)
        try:
            sim.start_all()
            time.sleep(0.3)

            # Crash P5 -> P4 becomes leader
            sim.crash_node(5)
            self.assertTrue(sim.wait_for_convergence(expected_leader=4, timeout=5.0))

            # Recover P5 -> P5 bullies its way back to leader
            sim.recover_node(5)
            self.assertTrue(sim.wait_for_convergence(expected_leader=5, timeout=5.0))
            self.assertTrue(sim.nodes[5].is_leader)
            self.assertFalse(sim.nodes[4].is_leader)
            for nid in (1, 2, 3, 4, 5):
                self.assertEqual(sim.nodes[nid].leader_id, 5)
        finally:
            sim.stop_all()

    def test_concurrent_elections_converge_without_split_brain(self) -> None:
        cfg = self._make_config()
        logger = TraceLogger(echo_console=False)
        sim = ClusterSimulator(config=cfg, logger=logger)
        try:
            sim.start_all()
            time.sleep(0.25)
            sim.crash_node(5)

            # Simultaneously start elections on P1, P2, and P3
            sim.nodes[1].start_election(reason="manual")
            sim.nodes[2].start_election(reason="manual")
            sim.nodes[3].start_election(reason="manual")

            self.assertTrue(sim.wait_for_convergence(expected_leader=4, timeout=5.0))
            leaders = [n.node_id for n in sim.alive_nodes() if n.is_leader]
            self.assertEqual(leaders, [4])
        finally:
            sim.stop_all()

    def test_cascading_crash_p5_and_p4_elects_p3(self) -> None:
        cfg = self._make_config()
        logger = TraceLogger(echo_console=False)
        sim = ClusterSimulator(config=cfg, logger=logger)
        try:
            sim.start_all()
            time.sleep(0.25)

            sim.crash_node(5)
            self.assertTrue(sim.wait_for_convergence(expected_leader=4, timeout=5.0))

            sim.crash_node(4)
            self.assertTrue(sim.wait_for_convergence(expected_leader=3, timeout=5.0))
            self.assertTrue(sim.nodes[3].is_leader)
            for nid in (1, 2, 3):
                self.assertEqual(sim.nodes[nid].leader_id, 3)
        finally:
            sim.stop_all()


if __name__ == "__main__":
    unittest.main(verbosity=2)
