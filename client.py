"""
Step 7: Multiprocessing Client Workers (`client.py`)
----------------------------------------------------
Defines independent client process entry points spawned via `multiprocessing`:
- `run_client_worker`: requests the shared lock, enters the critical section
  only upon acquisition, updates JSON/CSV storage, and releases the lock.
- `run_crashing_client`: acquires a lock and terminates abruptly (`os._exit(1)`)
  to demonstrate OS-level automatic lock cleanup on unexpected process failure.
"""

from __future__ import annotations

import os
import time
from typing import Any

from config import DEFAULT_CONFIG, LockServiceConfig
from exceptions import LockServiceError
from lock_manager import lock, unlock
from resource_store import perform_critical_section_update
from utils import log_event


def run_client_worker(
    client_id: str,
    resource_name: str,
    timeout: float,
    hold_duration: float = 1.0,
    iterations: int = 1,
    start_delay: float = 0.0,
    config: LockServiceConfig = DEFAULT_CONFIG,
    result_queue: Any = None,
    verbose: bool = True,
) -> dict[str, Any]:
    """Execute one or more lock-protected critical sections in a separate process."""
    if start_delay > 0:
        time.sleep(start_delay)

    summary: dict[str, Any] = {
        "client_id": client_id,
        "pid": os.getpid(),
        "resource_name": resource_name,
        "acquired_count": 0,
        "timeout_count": 0,
        "error_count": 0,
        "updates": [],
        "events": [],
    }

    for iteration in range(1, iterations + 1):
        if verbose:
            log_event(
                f"Requesting lock on '{resource_name}' (iteration {iteration}/{iterations}, "
                f"timeout={timeout:.2f}s).",
                client_id=client_id,
                log_file=config.service_log_file,
            )

        try:
            lock_res = lock(
                resource_name=resource_name,
                client_id=client_id,
                timeout=timeout,
                config=config,
                verbose=verbose,
            )
        except LockServiceError as exc:
            summary["error_count"] += 1
            summary["events"].append(
                {"iteration": iteration, "status": "ERROR", "message": str(exc)}
            )
            if verbose:
                log_event(
                    f"Lock acquisition error: {exc}",
                    client_id=client_id,
                    log_file=config.service_log_file,
                )
            continue

        if not lock_res.acquired:
            summary["timeout_count"] += 1
            summary["events"].append(
                {
                    "iteration": iteration,
                    "status": lock_res.status,
                    "wait_time": lock_res.wait_time,
                    "message": lock_res.message,
                }
            )
            if verbose:
                log_event(
                    f"Skipped critical section because lock was NOT granted "
                    f"(status={lock_res.status}, waited={lock_res.wait_time:.3f}s).",
                    client_id=client_id,
                    log_file=config.service_log_file,
                )
            continue

        summary["acquired_count"] += 1
        try:
            if verbose:
                log_event(
                    f"ENTERING critical section on '{resource_name}' "
                    f"(work duration={hold_duration:.2f}s)...",
                    client_id=client_id,
                    log_file=config.service_log_file,
                )

            update_info = perform_critical_section_update(
                client_id=client_id,
                pid=os.getpid(),
                resource_name=resource_name,
                hold_duration=hold_duration,
                config=config,
                notes=f"iteration_{iteration}",
            )
            summary["updates"].append(update_info)
            summary["events"].append(
                {
                    "iteration": iteration,
                    "status": "ACQUIRED",
                    "wait_time": lock_res.wait_time,
                    "counter_after": update_info["counter_after"],
                }
            )

            if verbose:
                log_event(
                    f"EXITING critical section (counter {update_info['counter_before']} -> "
                    f"{update_info['counter_after']}).",
                    client_id=client_id,
                    log_file=config.service_log_file,
                )
        except LockServiceError as exc:
            summary["error_count"] += 1
            summary["events"].append(
                {"iteration": iteration, "status": "RESOURCE_ERROR", "message": str(exc)}
            )
            if verbose:
                log_event(
                    f"Error inside critical section: {exc}",
                    client_id=client_id,
                    log_file=config.service_log_file,
                )
        finally:
            unlock_res = unlock(
                resource_name=resource_name,
                client_id=client_id,
                config=config,
                raise_on_error=False,
                verbose=verbose,
            )
            if not unlock_res.success:
                summary["error_count"] += 1

    if result_queue is not None:
        result_queue.put(summary)
    return summary


def run_crashing_client(
    client_id: str,
    resource_name: str,
    timeout: float = 3.0,
    hold_before_crash: float = 0.4,
    config: LockServiceConfig = DEFAULT_CONFIG,
    verbose: bool = True,
) -> None:
    """Acquire a lock and terminate unexpectedly via `os._exit(1)` without unlocking."""
    lock_res = lock(
        resource_name=resource_name,
        client_id=client_id,
        timeout=timeout,
        config=config,
        verbose=verbose,
    )
    if not lock_res.acquired:
        os._exit(2)

    time.sleep(hold_before_crash)
    if verbose:
        log_event(
            f"CRASHING unexpectedly while holding lock on '{resource_name}' "
            f"(without calling unlock)!",
            client_id=client_id,
            log_file=config.service_log_file,
        )
    # Force immediate OS process termination without Python cleanup/finally blocks.
    os._exit(1)
