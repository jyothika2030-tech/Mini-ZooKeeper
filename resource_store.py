"""
Step 6: Shared Resource Store (`resource_store.py`)
--------------------------------------------------
Manages the shared resource persisted in JSON (`shared_resource.json`) and
the operation audit trail persisted in CSV (`operations_log.csv`).
All modifications are intended to run inside a lock-protected critical section.
"""

import time
from typing import Any

from config import DEFAULT_CONFIG, LockServiceConfig
from utils import (
    append_csv_row,
    ensure_directories,
    initialize_csv,
    read_csv_rows,
    read_json,
    utc_timestamp,
    write_json_atomic,
)


CSV_HEADERS = [
    "timestamp_utc",
    "client_id",
    "pid",
    "resource_name",
    "action",
    "counter_before",
    "counter_after",
    "enter_perf_counter",
    "exit_perf_counter",
    "notes",
]


def reset_shared_store(
    resource_name: str | None = None,
    config: LockServiceConfig = DEFAULT_CONFIG,
) -> dict[str, Any]:
    """Reset both JSON shared resource state and CSV operation log for a clean run."""
    ensure_directories(config)
    target_resource = resource_name or config.default_resource_name

    initial_state: dict[str, Any] = {
        "resource_name": target_resource,
        "counter": 0,
        "last_updated_by": None,
        "last_updated_at": None,
        "operations_completed": 0,
    }
    write_json_atomic(config.shared_json_file, initial_state)

    if config.operations_csv_file.exists():
        config.operations_csv_file.unlink()
    initialize_csv(config.operations_csv_file, CSV_HEADERS)
    return initial_state


def ensure_shared_store(
    resource_name: str | None = None,
    config: LockServiceConfig = DEFAULT_CONFIG,
) -> dict[str, Any]:
    """Ensure JSON and CSV store files exist, initializing them if absent."""
    ensure_directories(config)
    initialize_csv(config.operations_csv_file, CSV_HEADERS)
    state = read_json(config.shared_json_file)
    if state is None:
        return reset_shared_store(resource_name=resource_name, config=config)
    return state


def perform_critical_section_update(
    client_id: str,
    pid: int,
    resource_name: str,
    hold_duration: float = 0.5,
    config: LockServiceConfig = DEFAULT_CONFIG,
    notes: str = "critical_section_increment",
) -> dict[str, Any]:
    """Read-modify-write the shared JSON counter and log to CSV inside the critical section.

    Because the read and write are separated by `hold_duration`, any failure of
    mutual exclusion would cause lost updates and overlapping perf_counter intervals.
    """
    ensure_shared_store(resource_name=resource_name, config=config)
    enter_ts = time.perf_counter()

    state = read_json(config.shared_json_file)
    counter_before = int(state.get("counter", 0))

    # Simulate critical-section processing work while holding the lock.
    if hold_duration > 0:
        time.sleep(hold_duration)

    counter_after = counter_before + 1
    now_utc = utc_timestamp()
    updated_state = {
        "resource_name": resource_name,
        "counter": counter_after,
        "last_updated_by": client_id,
        "last_updated_at": now_utc,
        "operations_completed": int(state.get("operations_completed", 0)) + 1,
    }
    write_json_atomic(config.shared_json_file, updated_state)

    exit_ts = time.perf_counter()
    append_csv_row(
        config.operations_csv_file,
        [
            now_utc,
            client_id,
            pid,
            resource_name,
            "UPDATE",
            counter_before,
            counter_after,
            f"{enter_ts:.6f}",
            f"{exit_ts:.6f}",
            notes,
        ],
    )
    return {
        "counter_before": counter_before,
        "counter_after": counter_after,
        "enter_perf_counter": enter_ts,
        "exit_perf_counter": exit_ts,
    }


def read_shared_state(config: LockServiceConfig = DEFAULT_CONFIG) -> dict[str, Any]:
    """Return the current JSON state of the shared resource."""
    return read_json(config.shared_json_file, default={})


def read_operation_history(config: LockServiceConfig = DEFAULT_CONFIG) -> list[dict[str, str]]:
    """Return all recorded critical-section operations from the CSV log."""
    return read_csv_rows(config.operations_csv_file)


def verify_no_overlapping_critical_sections(
    rows: list[dict[str, str]],
) -> tuple[bool, list[str]]:
    """Verify via CSV timestamps that no two critical sections overlapped."""
    intervals: list[tuple[float, float, str]] = []
    for row in rows:
        try:
            start = float(row["enter_perf_counter"])
            end = float(row["exit_perf_counter"])
            intervals.append((start, end, row.get("client_id", "unknown")))
        except (KeyError, ValueError):
            continue

    intervals.sort(key=lambda item: item[0])
    conflicts: list[str] = []
    for idx in range(1, len(intervals)):
        prev_start, prev_end, prev_client = intervals[idx - 1]
        curr_start, curr_end, curr_client = intervals[idx]
        if curr_start < prev_end:
            conflicts.append(
                f"Overlap between {prev_client} [{prev_start:.6f}, {prev_end:.6f}] "
                f"and {curr_client} [{curr_start:.6f}, {curr_end:.6f}]"
            )
    return len(conflicts) == 0, conflicts
