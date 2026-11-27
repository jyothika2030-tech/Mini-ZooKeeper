"""
Step 3: Utility Functions (`utils.py`)
--------------------------------------
Provides reusable helpers for pathlib directory management, resource name
sanitization, timestamped multiprocessing logging, and JSON/CSV I/O.
"""

import csv
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from config import DEFAULT_CONFIG, LockServiceConfig
from exceptions import LockStorageError, ResourceAccessError


_SAFE_NAME_PATTERN = re.compile(r"[^A-Za-z0-9_.-]+")


def ensure_directories(config: LockServiceConfig = DEFAULT_CONFIG) -> None:
    """Create required lock, data, and log directories if they do not exist."""
    try:
        config.locks_dir.mkdir(parents=True, exist_ok=True)
        config.data_dir.mkdir(parents=True, exist_ok=True)
        config.logs_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise LockStorageError(
            f"Failed to initialize service directories under '{config.base_dir}': {exc}"
        ) from exc


def sanitize_resource_name(resource_name: str) -> str:
    """Validate and normalize a resource name into a safe filesystem stem."""
    if not isinstance(resource_name, str) or not resource_name.strip():
        raise ValueError("resource_name must be a non-empty string.")

    cleaned = _SAFE_NAME_PATTERN.sub("_", resource_name.strip()).strip("._")
    if not cleaned:
        raise ValueError(
            f"resource_name '{resource_name}' contains no valid filename characters."
        )
    return cleaned


def get_lock_file_path(resource_name: str, locks_dir: Path) -> Path:
    """Return the Path to the dedicated OS lock file for a resource."""
    safe_name = sanitize_resource_name(resource_name)
    return locks_dir / f"{safe_name}.lock"


def get_metadata_file_path(resource_name: str, locks_dir: Path) -> Path:
    """Return the Path to the JSON metadata sidecar file for a resource lock."""
    safe_name = sanitize_resource_name(resource_name)
    return locks_dir / f"{safe_name}.meta.json"


def utc_timestamp() -> str:
    """Return an ISO-8601 UTC timestamp string."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def local_clock() -> str:
    """Return a compact local time string (HH:MM:SS.mmm) for console logs."""
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def log_event(
    message: str,
    client_id: str | None = None,
    log_file: Path | None = None,
    emit_console: bool = True,
) -> str:
    """Format and emit a timestamped, PID-tagged log message."""
    pid = os.getpid()
    actor = f"[{client_id} | PID {pid}]" if client_id else f"[PID {pid}]"
    formatted = f"[{local_clock()}] {actor} {message}"

    if emit_console:
        print(formatted, flush=True)

    if log_file is not None:
        try:
            log_file.parent.mkdir(parents=True, exist_ok=True)
            with log_file.open("a", encoding="utf-8") as fh:
                fh.write(formatted + "\n")
        except OSError:
            # Logging to disk should not break lock coordination itself.
            pass

    return formatted


def read_json(file_path: Path, default: Any = None) -> Any:
    """Read and parse a JSON file, returning `default` if it does not exist."""
    if not file_path.exists():
        return default
    try:
        with file_path.open("r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError) as exc:
        raise ResourceAccessError(
            f"Failed to read JSON file '{file_path}': {exc}"
        ) from exc


def write_json_atomic(file_path: Path, payload: Any) -> None:
    """Write JSON data safely using a temporary file in the same directory."""
    tmp_path = file_path.with_name(f".{file_path.name}.{os.getpid()}.tmp")
    try:
        file_path.parent.mkdir(parents=True, exist_ok=True)
        with tmp_path.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, file_path)
    except OSError as exc:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise ResourceAccessError(
            f"Failed to write JSON file '{file_path}': {exc}"
        ) from exc


def initialize_csv(file_path: Path, headers: list[str]) -> None:
    """Create a CSV file with headers if it does not already exist."""
    try:
        file_path.parent.mkdir(parents=True, exist_ok=True)
        if not file_path.exists() or file_path.stat().st_size == 0:
            with file_path.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(headers)
    except OSError as exc:
        raise ResourceAccessError(
            f"Failed to initialize CSV file '{file_path}': {exc}"
        ) from exc


def append_csv_row(file_path: Path, row: Iterable[Any]) -> None:
    """Append a single row to an existing CSV file."""
    try:
        with file_path.open("a", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(list(row))
            fh.flush()
    except OSError as exc:
        raise ResourceAccessError(
            f"Failed to append row to CSV file '{file_path}': {exc}"
        ) from exc


def read_csv_rows(file_path: Path) -> list[dict[str, str]]:
    """Read all rows of a CSV file as dictionaries."""
    if not file_path.exists():
        return []
    try:
        with file_path.open("r", newline="", encoding="utf-8") as fh:
            return list(csv.DictReader(fh))
    except OSError as exc:
        raise ResourceAccessError(
            f"Failed to read CSV file '{file_path}': {exc}"
        ) from exc
