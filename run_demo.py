"""Automated and Interactive Demo Runner for INT1405 Lab 04 (Bully Algorithm).

Usage:
    python run_demo.py                 # Run automated scenarios 1 (P5 crash) & 2 (P5 recovery)
    python run_demo.py --scenario 1    # Only Scenario 1: P5 crash -> P4 elected
    python run_demo.py --scenario 2    # Only Scenario 2: P5 crash -> P4 elected -> P5 recovery
    python run_demo.py --scenario 3    # Only Scenario 3: Concurrent elections (P1 & P2)
    python run_demo.py --interactive   # Manual interactive CLI (crash, recover, elect, status)
"""

import argparse
from pathlib import Path
import sys
import time

from bully import ClusterConfig, ClusterSimulator, TraceLogger


DEFAULT_LOG_PATH = Path(__file__).resolve().parent / "logs" / "election_trace.log"


def print_status(sim: ClusterSimulator) -> None:
    print("\n--- Cluster Status ---")
    for line in sim.cluster_status_lines():
        print(line)
    print("----------------------\n")


def run_scenario_1_crash_p5(sim: ClusterSimulator) -> bool:
    """Scenario 1: Active Leader P5 crashes -> P2 detects timeout -> P4 wins."""
    sim.logger.separator("SCENARIO 1: LEADER P5 CRASH & AUTOMATED ELECTION")
    sim.reset_all_metrics()
    time.sleep(0.5)  # Allow cluster to settle, then crash P5 before P2's next ping

    sim.crash_node(5)

    converged = sim.wait_for_convergence(expected_leader=4, timeout=8.0)
    time.sleep(0.3)

    metrics = sim.election_message_summary()
    sim.logger.log(
        "SYSTEM",
        (
            f"Convergence={'OK' if converged else 'FAILED'} | New Leader=P4 | "
            f"Messages: ELECTION={metrics['ELECTION']}, OK={metrics['OK']}, "
            f"COORDINATOR={metrics['COORDINATOR']} (Total={metrics['TOTAL_ELECTION_MSGS']})"
        ),
    )
    print_status(sim)
    return converged


def run_scenario_2_recover_p5(sim: ClusterSimulator) -> bool:
    """Scenario 2: Old Leader P5 recovers -> initiates election -> reclaims leadership."""
    sim.logger.separator("SCENARIO 2: OLD LEADER P5 RECOVERY (RE-ELECTION)")
    sim.reset_all_metrics()

    sim.recover_node(5)
    converged = sim.wait_for_convergence(expected_leader=5, timeout=6.0)
    time.sleep(0.3)

    metrics = sim.election_message_summary()
    sim.logger.log(
        "SYSTEM",
        (
            f"Convergence={'OK' if converged else 'FAILED'} | Reclaimed Leader=P5 | "
            f"Messages: ELECTION={metrics['ELECTION']}, OK={metrics['OK']}, "
            f"COORDINATOR={metrics['COORDINATOR']} (Total={metrics['TOTAL_ELECTION_MSGS']})"
        ),
    )
    print_status(sim)
    return converged


def run_scenario_3_concurrent(base_port: int, logger: TraceLogger) -> bool:
    """Scenario 3: Concurrent elections initiated simultaneously by P1 and P2."""
    logger.separator("SCENARIO 3: CONCURRENT ELECTIONS (P1 & P2 SIMULTANEOUS)")
    cfg = ClusterConfig.create_default(
        base_port=base_port,
        heartbeat_interval=0.7,
        heartbeat_timeout=0.35,
        max_missed_heartbeats=2,
        election_timeout=0.55,
        coordinator_timeout=1.4,
    )
    sim = ClusterSimulator(config=cfg, logger=logger)
    try:
        sim.start_all()
        time.sleep(0.4)
        sim.crash_node(5)
        sim.reset_all_metrics()

        # Trigger simultaneous elections from P1 and P2
        sim.nodes[1].start_election(reason="manual")
        sim.nodes[2].start_election(reason="manual")

        converged = sim.wait_for_convergence(expected_leader=4, timeout=6.0)
        time.sleep(0.3)
        metrics = sim.election_message_summary()
        logger.log(
            "SYSTEM",
            (
                f"Concurrent Election Convergence={'OK' if converged else 'FAILED'} | "
                f"Leader=P4 | Messages: ELECTION={metrics['ELECTION']}, OK={metrics['OK']}, "
                f"COORDINATOR={metrics['COORDINATOR']} (Total={metrics['TOTAL_ELECTION_MSGS']})"
            ),
        )
        print_status(sim)
        return converged
    finally:
        sim.stop_all()


def run_interactive(base_port: int, log_path: Path) -> None:
    """Interactive CLI allowing manual crash/recover/elect/status commands."""
    logger = TraceLogger(log_file=log_path, echo_console=True, reset_file=False)
    cfg = ClusterConfig.create_default(base_port=base_port)
    sim = ClusterSimulator(config=cfg, logger=logger)

    print("INT1405 Lab 04 — Interactive Bully Algorithm Simulator")
    print("Commands: status | crash <id> | recover <id> | elect <id> | metrics | help | quit")

    sim.start_all()
    print_status(sim)
    try:
        while True:
            try:
                raw = input("bully> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not raw:
                continue
            parts = raw.split()
            cmd = parts[0].lower()

            if cmd in ("quit", "exit", "q"):
                break
            elif cmd == "help":
                print("  status        - Show state, port, role, and leader of P1..P5")
                print("  crash <id>    - Terminate node P<id> (1..5)")
                print("  recover <id>  - Restart crashed node P<id> (triggers recovery election)")
                print("  elect <id>    - Manually initiate election on node P<id>")
                print("  metrics       - Show total ELECTION / OK / COORDINATOR message counts")
                print("  quit          - Stop all nodes and exit")
            elif cmd == "status":
                print_status(sim)
            elif cmd == "metrics":
                print("Election Metrics:", sim.election_message_summary())
            elif cmd in ("crash", "recover", "elect") and len(parts) == 2:
                try:
                    nid = int(parts[1].lstrip("Pp"))
                    if nid not in sim.nodes:
                        print("Invalid node ID. Choose 1..5.")
                        continue
                except ValueError:
                    print("Invalid node ID. Example: crash 5")
                    continue

                if cmd == "crash":
                    sim.crash_node(nid)
                elif cmd == "recover":
                    sim.recover_node(nid)
                elif cmd == "elect":
                    sim.trigger_election(nid)
            else:
                print("Unknown command. Type 'help' for usage.")
    finally:
        sim.stop_all()
        logger.log("SYSTEM", "Interactive session ended. All nodes stopped.")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="INT1405 Lab 04 — Bully Algorithm Leader Election Simulator"
    )
    parser.add_argument(
        "--scenario",
        choices=["all", "1", "2", "3"],
        default="all",
        help="Scenario to run (1=P5 crash, 2=P5 crash+recovery, 3=concurrent, all=1+2)",
    )
    parser.add_argument(
        "--interactive",
        action="store_true",
        help="Launch interactive CLI to manually crash/recover nodes",
    )
    parser.add_argument(
        "--base-port",
        type=int,
        default=5001,
        help="Starting TCP port for P1..P5 (default: 5001 -> 5001..5005)",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=DEFAULT_LOG_PATH,
        help="Path to execution trace log file",
    )
    args = parser.parse_args()

    if args.interactive:
        run_interactive(args.base_port, args.log_file)
        return 0

    logger = TraceLogger(
        log_file=args.log_file,
        echo_console=True,
        reset_file=True,
    )

    if args.scenario == "3":
        ok = run_scenario_3_concurrent(args.base_port, logger)
        return 0 if ok else 1

    # Stagger P2 slightly earlier so P2 naturally detects leader timeout first
    # (matches the textbook/slide Bully trace while using genuine TCP heartbeats).
    stagger = {1: 0.45, 2: 0.0, 3: 0.35, 4: 0.55, 5: 0.0}
    cfg = ClusterConfig.create_default(
        base_port=args.base_port,
        heartbeat_interval=0.7,
        heartbeat_timeout=0.35,
        max_missed_heartbeats=2,
        election_timeout=0.55,
        coordinator_timeout=1.4,
    )
    sim = ClusterSimulator(config=cfg, logger=logger, heartbeat_stagger=stagger)
    ok = True
    try:
        sim.start_all()
        if args.scenario in ("all", "1", "2"):
            ok = run_scenario_1_crash_p5(sim) and ok
        if args.scenario in ("all", "2"):
            ok = run_scenario_2_recover_p5(sim) and ok
    finally:
        sim.stop_all()

    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
