"""
Step 1: Configuration Module (`config.py`)
----------------------------------------
Centralizes all filesystem paths (managed via `pathlib.Path`), timing defaults,
and resource identifiers for the Distributed Lock Service (Mini ZooKeeper).
"""

from dataclasses import dataclass
from pathlib import Path


BASE_DIR: Path = Path(__file__).resolve().parent


@dataclass(frozen=True)
class LockServiceConfig:
    """Immutable configuration settings for the distributed lock service."""

    base_dir: Path = BASE_DIR
    locks_dir: Path = BASE_DIR / "locks"
    data_dir: Path = BASE_DIR / "data"
    logs_dir: Path = BASE_DIR / "logs"

    shared_json_file: Path = BASE_DIR / "data" / "shared_resource.json"
    operations_csv_file: Path = BASE_DIR / "data" / "operations_log.csv"
    service_log_file: Path = BASE_DIR / "logs" / "lock_service.log"

    default_resource_name: str = "shared_inventory"
    default_timeout: float = 5.0
    poll_interval: float = 0.1
    lock_bytes: int = 1


DEFAULT_CONFIG = LockServiceConfig()
