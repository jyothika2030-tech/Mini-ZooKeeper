# Step-by-Step Build & File Guide (Line-Wise Walkthrough)

This guide walks through each file in the **Distributed Lock Service (Mini ZooKeeper)** in exact build order, mapping every module directly to Sections 1–14 of the project specification.

---

## Step 1 — `config.py` (Configuration & `pathlib` Paths)
- Uses `pathlib.Path(__file__).resolve().parent` to locate the project root portably.
- Defines `LockServiceConfig` (`@dataclass(frozen=True)`) containing:
  - `locks_dir` (`locks/`) for dedicated `.lock` and `.meta.json` files
  - `data_dir` (`data/`) for `shared_resource.json` and `operations_log.csv`
  - `logs_dir` (`logs/`) for `lock_service.log`
  - `default_timeout` (`5.0` seconds), `poll_interval` (`0.1` seconds), `lock_bytes` (`1` byte)

## Step 2 — `exceptions.py` (Custom Error Hierarchy)
- `LockServiceError`: base exception class.
- `LockAcquisitionError`: invalid inputs (`resource_name`, `client_id`, `timeout`) or OS/storage failures during acquisition.
- `LockReleaseError` and `LockOwnershipError`: failed releases and unauthorized non-owner unlock attempts.
- `LockStorageError` and `ResourceAccessError`: filesystem, JSON, or CSV read/write errors.

## Step 3 — `utils.py` (Utilities, Logging, JSON & CSV Helpers)
- `ensure_directories(config)`: creates `locks/`, `data/`, and `logs/` using `Path.mkdir(parents=True, exist_ok=True)`.
- `sanitize_resource_name(resource_name)`: prevents empty strings or unsafe path characters.
- `get_lock_file_path()` / `get_metadata_file_path()`: builds `locks/<resource>.lock` and `locks/<resource>.meta.json`.
- `log_event()`: prints timestamped, `[client_id | PID ...]` messages and appends to `logs/lock_service.log`.
- `read_json()`, `write_json_atomic()`, `initialize_csv()`, `append_csv_row()`, `read_csv_rows()`: safe JSON/CSV storage helpers.

## Step 4 — `os_lock.py` (Operating-System-Level File Locking)
- `open_lock_fd(lock_file)`: opens `locks/<resource>.lock` via `os.open(..., os.O_RDWR | os.O_CREAT)` and ensures at least 1 byte exists.
- `try_acquire_os_lock(fd)`:
  - **Windows:** seeks to byte `0` (`os.lseek(fd, 0, os.SEEK_SET)`) and calls `msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)`.
  - **POSIX:** calls `fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)`.
  - Returns `False` on lock contention (`EACCES`, `EAGAIN`, `EDEADLK`, WinError `32`/`33`) without blocking indefinitely.
- `release_os_lock(fd)`: unlocks byte `0` (`LK_UNLCK` / `LOCK_UN`).
- `close_fd_safely(fd)`: closes descriptors cleanly so retries never leak handles.

## Step 5 — `lock_manager.py` (`lock()` and `unlock()` Core Logic)
- `LockResult`: structured response (`success`, `status`, `resource_name`, `client_id`, `wait_time`, `message`, `.acquired`, `.timed_out`).
- `DistributedLockManager.lock(resource_name, client_id, timeout)`:
  1. Validates parameters and initializes directories.
  2. Loops trying `try_acquire_os_lock(fd)`.
  3. If acquired: detects and logs any stale `.meta.json` left by a crashed process, writes fresh JSON ownership metadata, tracks the open `fd` in `_active_locks`, and returns `ACQUIRED`.
  4. If contended: closes the temporary `fd`, logs `WAITING` (including current owner info), tracks elapsed monotonic time, and returns `TIMEOUT` without granting ownership if `elapsed >= timeout`.
- `DistributedLockManager.unlock(resource_name, client_id, raise_on_error=False)`:
  1. Checks `_active_locks` to verify the calling process and `client_id` own the lock.
  2. Rejects non-owner processes (`UNAUTHORIZED` / `LockOwnershipError`) and unlocked resources (`NOT_LOCKED` / `LockReleaseError`).
  3. Deletes `.meta.json`, releases the OS lock, and closes `fd`.
- Exposes module-level `lock(...)` and `unlock(...)` backed by a cached manager per configuration.

## Step 6 — `resource_store.py` (Shared JSON & CSV Resource)
- `reset_shared_store()`: initializes `data/shared_resource.json` (`counter: 0`) and `data/operations_log.csv` headers.
- `perform_critical_section_update()`: reads the JSON counter, sleeps for `hold_duration` to simulate critical-section work, writes `counter + 1` atomically, and appends `enter_perf_counter` and `exit_perf_counter` to CSV.
- `verify_no_overlapping_critical_sections(rows)`: proves mutual exclusion mathematically from the CSV intervals.

## Step 7 — `client.py` (Multiprocessing Client Processes)
- `run_client_worker(...)`: runs inside a spawned `multiprocessing.Process` (Client A / Client B), requests the lock, enters the critical section only if `lock_res.acquired` is `True`, updates JSON/CSV, and always calls `unlock()` in `finally`.
- `run_crashing_client(...)`: acquires a lock and exits with `os._exit(1)` without calling `unlock()` to demonstrate OS kernel cleanup on unexpected process termination.

## Step 8 — `main.py` (End-to-End Demonstrations)
- `demo_mutual_exclusion`: spawns Client A and Client B competing for `shared_inventory` and verifies `counter == 2` and zero CSV interval overlaps.
- `demo_timeout`: Client A holds the lock for `1.4s` while Client B times out after `0.5s` without entering the critical section.
- `demo_invalid_unlock`: Client B in a separate process attempts to unlock Client A's lock and is denied.
- `demo_crash_recovery`: `Crashing-Client` crashes while holding the lock; `Client-Recovery` immediately acquires the recovered lock.

## Step 9 — `tests/test_lock_service.py` (Automated `unittest` Verification)
Run all 8 tests:
```powershell
python -m unittest discover -s tests -v
```
Tests verify acquisition, release, timeout without ownership, same-process and cross-process invalid unlocks, two-process mutual exclusion on JSON/CSV, unexpected process crash recovery, and input/storage error handling.
