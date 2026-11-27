"""
Step 8: Main Demonstration Runner (`main.py`)
---------------------------------------------
Runs interactive/CLI demonstrations of the Distributed Lock Service
(Mini ZooKeeper) using Python `multiprocessing`, OS-level file locking,
and JSON/CSV shared resource persistence.

Usage:
    python main.py
    python main.py --timeout 3.0 --hold 1.0
    python main.py --demo mutex
"""

from __future__ import annotations

import argparse
from multiprocessing import Process, Queue
import time
from typing import Any

from config import DEFAULT_CONFIG, LockServiceConfig
from client import run_client_worker, run_crashing_client
from lock_manager import lock, unlock
from resource_store import (
    read_operation_history,
    read_shared_state,
    reset_shared_store,
    verify_no_overlapping_critical_sections,
)
from utils import ensure_directories, log_event


def _print_banner(title: str) -> None:
    line = "=" * 72
    print(f"\n{line}\n{title}\n{line}", flush=True)


def _attempt_invalid_unlock_worker(
    resource_name: str,
    attacker_id: str,
    config: LockServiceConfig,
    result_queue: Any,
) -> None:
    """Separate process attempting to release a lock it does not own."""
    res = unlock(
        resource_name=resource_name,
        client_id=attacker_id,
        config=config,
        raise_on_error=False,
        verbose=True,
    )
    result_queue.put({"success": res.success, "status": res.status, "message": res.message})


def demo_mutual_exclusion(
    timeout: float,
    hold_duration: float,
    config: LockServiceConfig = DEFAULT_CONFIG,
) -> None:
    """Demo 1: Client A and Client B compete for the same shared resource."""
    _print_banner("DEMO 1: Mutual Exclusion Between Client A and Client B")
    resource = config.default_resource_name
    reset_shared_store(resource_name=resource, config=config)

    results: Queue = Queue()
    client_a = Process(
        target=run_client_worker,
        kwargs={
            "client_id": "Client-A",
            "resource_name": resource,
            "timeout": timeout,
            "hold_duration": hold_duration,
            "iterations": 1,
            "start_delay": 0.0,
            "config": config,
            "result_queue": results,
        },
    )
    client_b = Process(
        target=run_client_worker,
        kwargs={
            "client_id": "Client-B",
            "resource_name": resource,
            "timeout": timeout,
            "hold_duration": hold_duration,
            "iterations": 1,
            "start_delay": 0.15,
            "config": config,
            "result_queue": results,
        },
    )

    client_a.start()
    client_b.start()
    client_a.join()
    client_b.join()

    state = read_shared_state(config)
    rows = read_operation_history(config)
    ok_no_overlap, conflicts = verify_no_overlapping_critical_sections(rows)

    print("\n--- Demo 1 Verification Summary ---", flush=True)
    print(f"JSON Shared State (`{config.shared_json_file.name}`): {state}", flush=True)
    print(f"CSV Operations Recorded (`{config.operations_csv_file.name}`): {len(rows)}", flush=True)
    print(f"Mutual Exclusion Verified (zero overlap): {ok_no_overlap}", flush=True)
    if conflicts:
        print(f"Conflicts detected: {conflicts}", flush=True)


def demo_timeout(
    hold_duration: float = 1.4,
    short_timeout: float = 0.5,
    config: LockServiceConfig = DEFAULT_CONFIG,
) -> None:
    """Demo 2: Client B times out when Client A holds the lock past B's timeout."""
    _print_banner("DEMO 2: Timeout Management (Client B Expires Without Ownership)")
    resource = "timeout_resource"
    reset_shared_store(resource_name=resource, config=config)

    results: Queue = Queue()
    client_a = Process(
        target=run_client_worker,
        kwargs={
            "client_id": "Client-A",
            "resource_name": resource,
            "timeout": 3.0,
            "hold_duration": hold_duration,
            "iterations": 1,
            "start_delay": 0.0,
            "config": config,
            "result_queue": results,
        },
    )
    client_b = Process(
        target=run_client_worker,
        kwargs={
            "client_id": "Client-B",
            "resource_name": resource,
            "timeout": short_timeout,
            "hold_duration": 0.2,
            "iterations": 1,
            "start_delay": 0.15,
            "config": config,
            "result_queue": results,
        },
    )

    client_a.start()
    client_b.start()
    client_a.join()
    client_b.join()

    summaries = [results.get(), results.get()]
    print("\n--- Demo 2 Verification Summary ---", flush=True)
    for item in sorted(summaries, key=lambda x: x["client_id"]):
        print(
            f"{item['client_id']}: acquired={item['acquired_count']}, "
            f"timeouts={item['timeout_count']}, events={item['events']}",
            flush=True,
        )


def demo_invalid_unlock(config: LockServiceConfig = DEFAULT_CONFIG) -> None:
    """Demo 3: Prevent a non-owner process from unlocking another client's lock."""
    _print_banner("DEMO 3: Non-Owner Unlock Prevention")
    resource = "ownership_resource"

    res_a = lock(resource, "Client-A", timeout=2.0, config=config)
    print(f"Owner acquisition status: {res_a.status}", flush=True)

    queue: Queue = Queue()
    rogue = Process(
        target=_attempt_invalid_unlock_worker,
        args=(resource, "Client-B", config, queue),
    )
    rogue.start()
    rogue.join()
    rogue_result = queue.get()
    print(f"Non-owner unlock attempt result: {rogue_result}", flush=True)

    rel_a = unlock(resource, "Client-A", config=config)
    print(f"Legitimate owner unlock status: {rel_a.status}", flush=True)


def demo_crash_recovery(config: LockServiceConfig = DEFAULT_CONFIG) -> None:
    """Demo 4: OS releases file lock automatically after unexpected process termination."""
    _print_banner("DEMO 4: Unexpected Process Termination & OS Lock Recovery")
    resource = "crash_recovery_resource"
    reset_shared_store(resource_name=resource, config=config)

    crasher = Process(
        target=run_crashing_client,
        kwargs={
            "client_id": "Crashing-Client",
            "resource_name": resource,
            "timeout": 2.0,
            "hold_before_crash": 0.3,
            "config": config,
        },
    )
    crasher.start()
    crasher.join()
    log_event(
        f"Crashing-Client terminated with OS exit code {crasher.exitcode}.",
        client_id="Coordinator",
        log_file=config.service_log_file,
    )

    # Slight pause just to visually separate phases, then Client-B acquires cleanly.
    time.sleep(0.1)
    recovery_q: Queue = Queue()
    survivor = Process(
        target=run_client_worker,
        kwargs={
            "client_id": "Client-Recovery",
            "resource_name": resource,
            "timeout": 2.0,
            "hold_duration": 0.2,
            "iterations": 1,
            "start_delay": 0.0,
            "config": config,
            "result_queue": recovery_q,
        },
    )
    survivor.start()
    survivor.join()
    print(f"Recovery summary: {recovery_q.get()}", flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Distributed Lock Service (Mini ZooKeeper) Demonstration"
    )
    parser.add_argument(
        "--demo",
        choices=["all", "mutex", "timeout", "invalid-unlock", "crash"],
        default="all",
        help="Select which demonstration scenario to execute (default: all).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_CONFIG.default_timeout,
        help="Lock acquisition timeout in seconds for the mutual exclusion demo.",
    )
    parser.add_argument(
        "--hold",
        type=float,
        default=1.0,
        help="Critical-section work duration in seconds for Demo 1.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ensure_directories(DEFAULT_CONFIG)

    if args.demo in ("all", "mutex"):
        demo_mutual_exclusion(timeout=args.timeout, hold_duration=args.hold)
    if args.demo in ("all", "timeout"):
        demo_timeout()
    if args.demo in ("all", "invalid-unlock"):
        demo_invalid_unlock()
    if args.demo in ("all", "crash"):
        demo_crash_recovery()


if __name__ == "__main__":
    main()
