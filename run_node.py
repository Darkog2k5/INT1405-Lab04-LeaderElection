"""Standalone Process Launcher for running a single BullyNode in its own terminal.

Example (open 5 terminals for P1..P5):
    python run_node.py --id 5
    python run_node.py --id 4
    python run_node.py --id 3
    python run_node.py --id 2
    python run_node.py --id 1

Press Ctrl+C in the P5 terminal to simulate a real OS process crash of the Leader,
then watch P1..P4 automatically detect the timeout and elect P4!
Restart `python run_node.py --id 5 --recover` to observe P5 reclaiming leadership.
"""

import argparse
import signal
import sys
import time

from bully import BullyNode, ClusterConfig, TraceLogger


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run a single Bully Algorithm node as an independent TCP server process."
    )
    parser.add_argument("--id", type=int, required=True, choices=[1, 2, 3, 4, 5], help="Node ID (1..5)")
    parser.add_argument("--base-port", type=int, default=5001, help="Base TCP port (default: 5001)")
    parser.add_argument(
        "--recover",
        action="store_true",
        help="Start in recovery mode (immediately initiate Bully Election upon boot)",
    )
    args = parser.parse_args()

    cfg = ClusterConfig.create_default(base_port=args.base_port)
    logger = TraceLogger(echo_console=True, include_timestamps_on_console=True)
    node = BullyNode(
        node_id=args.id,
        config=cfg,
        logger=logger,
        initial_leader_id=cfg.highest_id,
    )

    running = True

    def _handle_sigint(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _handle_sigint)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_sigint)

    logger.log(
        node.label,
        f"Starting standalone TCP node on {node.address.host}:{node.address.port} "
        f"(initial leader=P{cfg.highest_id}, recover={args.recover})",
    )
    node.start(initiate_election=args.recover)

    try:
        while running:
            time.sleep(0.2)
    finally:
        node.stop()
        logger.log(node.label, "Process terminated.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
