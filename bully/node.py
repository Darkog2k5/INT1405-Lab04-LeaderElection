"""BullyNode: Real TCP socket process/thread implementing the Bully Algorithm."""

from collections import Counter
from enum import Enum
import socket
import threading
import time
from typing import Dict, List, Optional

from .config import ClusterConfig, NodeAddress
from .logger import TraceLogger
from .protocol import (
    Message,
    MessageType,
    recv_message,
    send_message,
    send_tcp_message,
)


class NodeState(str, Enum):
    """Finite state machine states of a Bully Algorithm node."""

    STOPPED = "STOPPED"
    ACTIVE = "ACTIVE"
    ELECTION_IN_PROGRESS = "ELECTION_IN_PROGRESS"
    WAITING_COORDINATOR = "WAITING_COORDINATOR"


class BullyNode:
    """Single distributed node communicating over real TCP sockets on 127.0.0.1."""

    def __init__(
        self,
        node_id: int,
        config: ClusterConfig,
        logger: Optional[TraceLogger] = None,
        initial_leader_id: Optional[int] = None,
        heartbeat_initial_delay: float = 0.0,
    ) -> None:
        if node_id not in config.nodes:
            raise ValueError(f"Unknown node_id {node_id}; expected one of {config.node_ids}")

        self.node_id: int = node_id
        self.address: NodeAddress = config.nodes[node_id]
        self.label: str = self.address.label
        self.config: ClusterConfig = config
        self.logger: TraceLogger = logger or TraceLogger()
        self._heartbeat_initial_delay: float = heartbeat_initial_delay

        self._state_lock = threading.Lock()
        self._state: NodeState = NodeState.STOPPED
        self._leader_id: Optional[int] = initial_leader_id
        self._missed_heartbeats: int = 0
        self._election_epoch: int = 0

        self._stop_event = threading.Event()
        self._ok_event = threading.Event()
        self._coordinator_event = threading.Event()

        self._server_sock: Optional[socket.socket] = None
        self._listener_thread: Optional[threading.Thread] = None
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._worker_threads: List[threading.Thread] = []
        self._worker_lock = threading.Lock()

        self._metrics_lock = threading.Lock()
        self._sent_counts: Counter[str] = Counter()
        self._recv_counts: Counter[str] = Counter()

    # ------------------------------------------------------------------
    # Public inspection properties
    # ------------------------------------------------------------------

    @property
    def state(self) -> NodeState:
        with self._state_lock:
            return self._state

    @property
    def leader_id(self) -> Optional[int]:
        with self._state_lock:
            return self._leader_id

    @property
    def is_alive(self) -> bool:
        return not self._stop_event.is_set() and self.state != NodeState.STOPPED

    @property
    def is_leader(self) -> bool:
        with self._state_lock:
            return self._state != NodeState.STOPPED and self._leader_id == self.node_id

    def get_metrics(self) -> Dict[str, Dict[str, int]]:
        """Return a snapshot of sent and received message counts by type."""
        with self._metrics_lock:
            return {
                "sent": dict(self._sent_counts),
                "received": dict(self._recv_counts),
            }

    def reset_metrics(self) -> None:
        with self._metrics_lock:
            self._sent_counts.clear()
            self._recv_counts.clear()

    # ------------------------------------------------------------------
    # Lifecycle: start / crash / stop
    # ------------------------------------------------------------------

    def start(self, initiate_election: bool = False) -> None:
        """Bind the node's TCP socket and start listener + heartbeat threads."""
        with self._state_lock:
            if self._state != NodeState.STOPPED:
                return
            self._stop_event.clear()
            self._ok_event.clear()
            self._coordinator_event.clear()
            self._missed_heartbeats = 0

            server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server_sock.bind((self.address.host, self.address.port))
            server_sock.listen(32)
            server_sock.settimeout(0.15)
            self._server_sock = server_sock
            self._state = NodeState.ACTIVE

        self._listener_thread = threading.Thread(
            target=self._listener_loop,
            name=f"{self.label}-listener",
            daemon=True,
        )
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"{self.label}-heartbeat",
            daemon=True,
        )
        self._listener_thread.start()
        self._heartbeat_thread.start()

        if initiate_election:
            self.start_election(reason="recovery")

    def stop(self) -> None:
        """Gracefully shut down or simulate a hard crash by closing the TCP socket."""
        with self._state_lock:
            if self._state == NodeState.STOPPED and self._stop_event.is_set():
                return
            self._stop_event.set()
            self._state = NodeState.STOPPED
            self._ok_event.set()
            self._coordinator_event.set()
            sock = self._server_sock
            self._server_sock = None

        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

        for thread in (self._listener_thread, self._heartbeat_thread):
            if thread is not None and thread.is_alive() and thread is not threading.current_thread():
                thread.join(timeout=1.5)

        with self._worker_lock:
            workers = list(self._worker_threads)
            self._worker_threads.clear()
        for worker in workers:
            if worker.is_alive() and worker is not threading.current_thread():
                worker.join(timeout=1.0)

    def crash(self) -> None:
        """Alias for stop() representing an abrupt node crash."""
        self.stop()

    # ------------------------------------------------------------------
    # Internal networking & thread management
    # ------------------------------------------------------------------

    def _spawn_worker(self, target, *args) -> None:
        if self._stop_event.is_set():
            return
        thread = threading.Thread(target=target, args=args, daemon=True)
        with self._worker_lock:
            self._worker_threads = [t for t in self._worker_threads if t.is_alive()]
            self._worker_threads.append(thread)
        thread.start()

    def _record_sent(self, msg_type: MessageType) -> None:
        with self._metrics_lock:
            self._sent_counts[msg_type.value] += 1

    def _record_recv(self, msg_type: MessageType) -> None:
        with self._metrics_lock:
            self._recv_counts[msg_type.value] += 1

    def _send_to_peer(
        self,
        peer_id: int,
        message: Message,
        timeout: Optional[float] = None,
        expect_reply: bool = False,
    ) -> Optional[Message]:
        """Send a protocol message to `peer_id` over a real TCP connection."""
        peer = self.config.nodes[peer_id]
        self._record_sent(message.msg_type)
        reply = send_tcp_message(
            host=peer.host,
            port=peer.port,
            message=message,
            timeout=timeout if timeout is not None else self.config.socket_timeout,
            expect_reply=expect_reply,
        )
        if reply is not None:
            self._record_recv(reply.msg_type)
        return reply

    def _listener_loop(self) -> None:
        """Accept incoming TCP connections and dispatch each message."""
        while not self._stop_event.is_set():
            sock = self._server_sock
            if sock is None:
                break
            try:
                conn, _ = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            self._spawn_worker(self._handle_connection, conn)

    def _handle_connection(self, conn: socket.socket) -> None:
        """Read one framed Message from an accepted TCP socket and process it."""
        with conn:
            conn.settimeout(self.config.socket_timeout)
            try:
                msg = recv_message(conn)
            except (OSError, ValueError):
                return
            if msg is None or self._stop_event.is_set():
                return

            self._record_recv(msg.msg_type)

            if msg.msg_type == MessageType.HEARTBEAT:
                ack = Message(
                    msg_type=MessageType.HEARTBEAT_ACK,
                    sender_id=self.node_id,
                    payload={"leader_id": self.leader_id},
                )
                try:
                    self._record_sent(ack.msg_type)
                    send_message(conn, ack)
                except OSError:
                    pass
                return

            if msg.msg_type == MessageType.ELECTION:
                self._handle_election_message(msg)
            elif msg.msg_type == MessageType.OK:
                self._handle_ok_message(msg)
            elif msg.msg_type == MessageType.COORDINATOR:
                self._handle_coordinator_message(msg)

    # ------------------------------------------------------------------
    # Automated Failure Detection (Heartbeat loop)
    # ------------------------------------------------------------------

    def _heartbeat_loop(self) -> None:
        """Periodically ping the current Leader; start election on timeout."""
        if self._heartbeat_initial_delay > 0:
            if self._stop_event.wait(self._heartbeat_initial_delay):
                return

        while not self._stop_event.is_set():
            if self._stop_event.wait(self.config.heartbeat_interval):
                break

            with self._state_lock:
                state = self._state
                leader_id = self._leader_id

            if state != NodeState.ACTIVE:
                continue
            if leader_id is None:
                self.start_election(reason="no_leader")
                continue
            if leader_id == self.node_id:
                continue

            hb = Message(msg_type=MessageType.HEARTBEAT, sender_id=self.node_id)
            try:
                reply = self._send_to_peer(
                    leader_id,
                    hb,
                    timeout=self.config.heartbeat_timeout,
                    expect_reply=True,
                )
                if reply is not None and reply.msg_type == MessageType.HEARTBEAT_ACK:
                    with self._state_lock:
                        self._missed_heartbeats = 0
                    continue
            except OSError:
                pass

            if self._stop_event.is_set():
                break

            trigger_election = False
            with self._state_lock:
                if self._state == NodeState.ACTIVE and self._leader_id == leader_id:
                    self._missed_heartbeats += 1
                    if self._missed_heartbeats >= self.config.max_missed_heartbeats:
                        self._missed_heartbeats = 0
                        trigger_election = True

            if trigger_election:
                self.logger.log(self.label, "Timeout detected! Initiating Election...")
                self.start_election(reason="heartbeat_timeout")

    # ------------------------------------------------------------------
    # Bully Algorithm Protocol Logic
    # ------------------------------------------------------------------

    def start_election(self, reason: str = "manual") -> bool:
        """Initiate a Bully election if this node is not already running one."""
        with self._state_lock:
            if self._stop_event.is_set() or self._state == NodeState.STOPPED:
                return False
            if self._state in (NodeState.ELECTION_IN_PROGRESS, NodeState.WAITING_COORDINATOR):
                return False
            self._state = NodeState.ELECTION_IN_PROGRESS
            self._election_epoch += 1
            epoch = self._election_epoch
            self._ok_event.clear()
            self._coordinator_event.clear()

        self._spawn_worker(self._run_election, epoch, reason)
        return True

    def _run_election(self, epoch: int, reason: str) -> None:
        """Execute one Bully Algorithm election round."""
        if reason == "recovery":
            self.logger.log(self.label, "Recovered! Initiating Bully Election...")

        higher_peers = [pid for pid in self.config.node_ids if pid > self.node_id]

        # Highest-ID node automatically wins without waiting
        if not higher_peers:
            self.logger.log(self.label, "Highest node ID in cluster -> NEW LEADER!")
            self._declare_victory(epoch)
            return

        targets_str = ", ".join(self.config.nodes[pid].label for pid in higher_peers)
        self.logger.log(self.label, f"Send ELECTION -> {targets_str}")

        election_msg = Message(
            msg_type=MessageType.ELECTION,
            sender_id=self.node_id,
            payload={"epoch": epoch},
        )

        # Send ELECTION concurrently so dead nodes do not delay live higher nodes
        send_threads = []
        for pid in higher_peers:
            t = threading.Thread(
                target=self._send_fire_and_forget,
                args=(pid, election_msg),
                daemon=True,
            )
            t.start()
            send_threads.append(t)

        # Wait up to T_ok for any OK reply from a higher-ID node
        got_ok = self._ok_event.wait(timeout=self.config.election_timeout)

        for t in send_threads:
            t.join(timeout=0.05)

        if self._stop_event.is_set():
            return

        # Check if a COORDINATOR message already resolved this election
        if self._coordinator_event.is_set():
            return

        if got_ok:
            with self._state_lock:
                if self._election_epoch != epoch or self._state != NodeState.ELECTION_IN_PROGRESS:
                    return
                self._state = NodeState.WAITING_COORDINATOR

            # Wait up to T_coord for the winning higher node to broadcast COORDINATOR
            got_coord = self._coordinator_event.wait(timeout=self.config.coordinator_timeout)
            if self._stop_event.is_set() or got_coord:
                return

            # Higher node crashed after sending OK before declaring victory -> retry
            with self._state_lock:
                if self._election_epoch != epoch or self._state != NodeState.WAITING_COORDINATOR:
                    return
                self._state = NodeState.ACTIVE

            self.logger.log(
                self.label,
                "Timeout waiting for COORDINATOR -> Restarting Election...",
            )
            self.start_election(reason="coordinator_timeout")
            return

        # No OK received within election_timeout -> this node is the new Leader!
        with self._state_lock:
            if self._election_epoch != epoch or self._state != NodeState.ELECTION_IN_PROGRESS:
                return

        self.logger.log(self.label, f"Timeout waiting for {targets_str} -> NEW LEADER!")
        self._declare_victory(epoch)

    def _declare_victory(self, epoch: int) -> None:
        """Promote self to Leader and broadcast COORDINATOR to all lower-ID nodes."""
        with self._state_lock:
            if self._stop_event.is_set() or self._election_epoch != epoch:
                return
            self._leader_id = self.node_id
            self._state = NodeState.ACTIVE
            self._missed_heartbeats = 0
            self._coordinator_event.set()

        lower_peers = [pid for pid in self.config.node_ids if pid < self.node_id]
        if lower_peers:
            targets_str = ", ".join(self.config.nodes[pid].label for pid in lower_peers)
            self.logger.log(
                self.label,
                f"Broadcast COORDINATOR victory to {targets_str}",
            )
            coord_msg = Message(
                msg_type=MessageType.COORDINATOR,
                sender_id=self.node_id,
                payload={"leader_id": self.node_id},
            )
            threads = []
            for pid in lower_peers:
                t = threading.Thread(
                    target=self._send_fire_and_forget,
                    args=(pid, coord_msg),
                    daemon=True,
                )
                t.start()
                threads.append(t)
            for t in threads:
                t.join(timeout=self.config.socket_timeout + 0.1)

    def _send_fire_and_forget(self, peer_id: int, message: Message) -> None:
        try:
            self._send_to_peer(peer_id, message, expect_reply=False)
        except OSError:
            pass

    def _handle_election_message(self, msg: Message) -> None:
        """Handle incoming ELECTION from a lower-ID node: reply OK and take over."""
        if msg.sender_id >= self.node_id:
            return

        sender_label = self.config.nodes[msg.sender_id].label
        self.logger.log(self.label, f"Recv ELECTION (from {sender_label}) -> Reply OK")

        ok_msg = Message(
            msg_type=MessageType.OK,
            sender_id=self.node_id,
            payload={"in_reply_to": msg.sender_id},
        )
        self._send_fire_and_forget(msg.sender_id, ok_msg)

        # Bully rule: immediately start own election if not already participating
        self.start_election(reason="received_election")

    def _handle_ok_message(self, msg: Message) -> None:
        """Handle OK from a higher-ID node: step aside and wait for COORDINATOR."""
        if msg.sender_id > self.node_id:
            self._ok_event.set()

    def _handle_coordinator_message(self, msg: Message) -> None:
        """Handle COORDINATOR broadcast announcing the cluster leader."""
        new_leader = int(msg.payload.get("leader_id", msg.sender_id))

        # Bully rule: if a lower-ID node claims leadership while we are alive,
        # usurp leadership by starting an election.
        if new_leader < self.node_id:
            self.start_election(reason="usurp_lower_leader")
            return

        with self._state_lock:
            self._leader_id = new_leader
            self._state = NodeState.ACTIVE
            self._missed_heartbeats = 0
            self._ok_event.set()
            self._coordinator_event.set()
