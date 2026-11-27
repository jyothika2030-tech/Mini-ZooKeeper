# Distributed Lock Service (Mini ZooKeeper)

A modular Python 3 demonstration of process-level coordination and mutual exclusion using **operating-system-level file locking**, **`multiprocessing`**, **`pathlib`**, **JSON**, and **CSV**.

---

## 1. Project Overview & Problem Statement

### Problem Statement
When multiple independent processes try to read and update the same shared resource (such as a file, counter, or database record) simultaneously without coordination, race conditions occur. One process can overwrite another's changes, causing **lost updates**, **duplicate operations**, and **inconsistent data**.

### Objective
Build a local **Distributed Lock Service (Mini ZooKeeper)** that enforces **mutual exclusion**: only one client process at a time can enter the critical section and modify a shared resource, while competing processes wait up to a configurable timeout and cannot unlock locks they do not own.

---

## 2. Technology Stack

| Component | Technology Used | Purpose |
| :--- | :--- | :--- |
| Language | Python 3 (3.12+) | Core implementation |
| Path Management | `pathlib.Path` | Cross-platform lock, data, and log paths |
| Process Management | `multiprocessing` | Independent Client A and Client B OS processes |
| OS-Level Locking | `msvcrt.locking` (Windows) / `fcntl.flock` (POSIX) | Kernel-enforced non-blocking exclusive file locks |
| Data Storage | JSON & CSV | Shared resource state + lock metadata (JSON) and audit log (CSV) |
| Automated Testing | `unittest` | Unit and multiprocessing integration test suite |

---

## 3. Project Architecture (Step-by-Step Modular Files)

1. `config.py` — Centralized `LockServiceConfig` dataclass and `pathlib.Path` directories.
2. `exceptions.py` — Domain exceptions (`LockAcquisitionError`, `LockReleaseError`, `LockOwnershipError`, `LockStorageError`, `ResourceAccessError`).
3. `utils.py` — Directory creation, resource name sanitization, timestamped PID logging, atomic JSON I/O, and CSV helpers.
4. `os_lock.py` — Low-level OS file-locking wrappers (`open_lock_fd`, `try_acquire_os_lock`, `release_os_lock`, `close_fd_safely`).
5. `lock_manager.py` — `DistributedLockManager`, `LockResult`, and the `lock()` / `unlock()` APIs with timeout tracking, ownership checks, and crash recovery.
6. `resource_store.py` — JSON shared counter (`data/shared_resource.json`) and CSV critical-section audit log (`data/operations_log.csv`) plus overlap verification.
7. `client.py` — Multiprocessing client workers (`run_client_worker`, `run_crashing_client`).
8. `main.py` — CLI demo runner showcasing mutual exclusion, timeout expiry, non-owner unlock rejection, and crash recovery.
9. `tests/test_lock_service.py` — Automated `unittest` verification suite (8 tests).
10. `STEP_BY_STEP_GUIDE.md` — Line-by-line / file-by-file build and execution walkthrough.

---

## 4. How `lock()` and `unlock()` Work

### `lock(resource_name, client_id, timeout=5.0, config=None)`
- Validates `resource_name`, `client_id`, and `timeout` (`>= 0`).
- Opens the dedicated lock file `locks/<resource_name>.lock` via `os.open`.
- Attempts an **OS-level non-blocking exclusive lock** (`msvcrt.locking(..., LK_NBLCK, 1)` on Windows or `fcntl.flock(..., LOCK_EX | LOCK_NB)` on POSIX) — **never** relying on simple file-existence checks or boolean variables.
- **If acquired:** writes JSON owner metadata to `locks/<resource_name>.meta.json` (`client_id`, `pid`, `acquired_at`) and returns `LockResult(success=True, status="ACQUIRED", ...)`.
- **If already held:** closes the temporary file descriptor, logs a waiting message identifying the current holder, sleeps for `poll_interval`, and retries until either the lock is freed or `timeout` expires.
- **If timeout expires:** returns `LockResult(success=False, status="TIMEOUT", ...)` and **does not grant ownership**.

### `unlock(resource_name, client_id, config=None, raise_on_error=False)`
- Verifies that the calling process actively holds the lock handle **and** that `held.client_id == client_id`.
- **Non-owner prevention:** if another client or another process holds the lock, `unlock()` refuses the request (`status="UNAUTHORIZED"` or raises `LockOwnershipError` when `raise_on_error=True`).
- **Owner release:** removes `locks/<resource_name>.meta.json` while still holding the OS lock, releases the OS lock (`LK_UNLCK` / `LOCK_UN`), and closes the file descriptor so waiting processes can immediately acquire it.

---

## 5. Mutual Exclusion & Critical Sections

A **critical section** is the code block where a client reads `data/shared_resource.json`, performs work, writes the incremented counter, and logs `[enter_perf_counter, exit_perf_counter]` to `data/operations_log.csv`.

Because `lock()` grants the OS-level exclusive lock to only one process at a time:
1. Client A acquires the lock and enters the critical section.
2. Client B tries `lock()`, sees the OS lock conflict, and waits.
3. Client A finishes updating JSON/CSV and calls `unlock()`.
4. Client B immediately acquires the lock and enters the critical section.
5. `verify_no_overlapping_critical_sections()` confirms zero interval overlap and zero lost updates.

If a process crashes unexpectedly (`os._exit(1)`) without calling `unlock()`, the operating system automatically closes its open file descriptors and releases the OS file lock so subsequent clients recover without deadlocking.

---

## 6. Execution Instructions

Run all commands from the project root (`OJT PP`):

### Run Automated Tests (`unittest`)
```powershell
python -m unittest discover -s tests -v
```

### Run All Demonstrations
```powershell
python main.py
```

### Run Individual Demos or Custom Timeout
```powershell
python main.py --demo mutex --timeout 5.0 --hold 1.0
python main.py --demo timeout
python main.py --demo invalid-unlock
python main.py --demo crash
```

---

## 7. Observed Sample Outputs

### Test Run (`python -m unittest discover -s tests -v`)
```text
test_file_storage_error_handling (test_lock_service.TestDistributedLockService.test_file_storage_error_handling) ... ok
test_input_and_module_level_api_validation (test_lock_service.TestDistributedLockService.test_input_and_module_level_api_validation) ... ok
test_invalid_unlock_requests_same_and_cross_process (test_lock_service.TestDistributedLockService.test_invalid_unlock_requests_same_and_cross_process) ... ok
test_lock_release (test_lock_service.TestDistributedLockService.test_lock_release) ... ok
test_successful_lock_acquisition (test_lock_service.TestDistributedLockService.test_successful_lock_acquisition) ... ok
test_timeout_behavior_does_not_grant_ownership (test_lock_service.TestDistributedLockService.test_timeout_behavior_does_not_grant_ownership) ... ok
test_two_processes_competing_and_mutual_exclusion (test_lock_service.TestDistributedLockService.test_two_processes_competing_and_mutual_exclusion) ... ok
test_unexpected_process_termination_releases_os_lock (test_lock_service.TestDistributedLockService.test_unexpected_process_termination_releases_os_lock) ... ok

----------------------------------------------------------------------
Ran 8 tests in 4.924s

OK
```

### Demo Run (`python main.py`)
```text
========================================================================
DEMO 1: Mutual Exclusion Between Client A and Client B
========================================================================
[10:27:54.622] [Client-A | PID 16372] Requesting lock on 'shared_inventory' (iteration 1/1, timeout=5.00s).
[10:27:54.631] [Client-A | PID 16372] ACQUIRED lock on 'shared_inventory' (wait_time=0.000s, lock_file='shared_inventory.lock').
[10:27:54.631] [Client-A | PID 16372] ENTERING critical section on 'shared_inventory' (work duration=1.00s)...
[10:27:54.818] [Client-B | PID 6000] Requesting lock on 'shared_inventory' (iteration 1/1, timeout=5.00s).
[10:27:54.841] [Client-B | PID 6000] WAITING for lock on 'shared_inventory' (held by 'Client-A' (PID 16372), timeout=5.00s)...
[10:27:55.643] [Client-A | PID 16372] EXITING critical section (counter 0 -> 1).
[10:27:55.650] [Client-A | PID 16372] RELEASED lock on 'shared_inventory'.
[10:27:55.683] [Client-B | PID 6000] ACQUIRED lock on 'shared_inventory' (wait_time=0.844s, lock_file='shared_inventory.lock').
[10:27:55.685] [Client-B | PID 6000] ENTERING critical section on 'shared_inventory' (work duration=1.00s)...
[10:27:56.700] [Client-B | PID 6000] EXITING critical section (counter 1 -> 2).
[10:27:56.702] [Client-B | PID 6000] RELEASED lock on 'shared_inventory'.

--- Demo 1 Verification Summary ---
JSON Shared State (`shared_resource.json`): {'resource_name': 'shared_inventory', 'counter': 2, 'last_updated_by': 'Client-B', 'last_updated_at': '2026-11-27T04:57:56.695+00:00', 'operations_completed': 2}
CSV Operations Recorded (`operations_log.csv`): 2
Mutual Exclusion Verified (zero overlap): True

========================================================================
DEMO 2: Timeout Management (Client B Expires Without Ownership)
========================================================================
[10:27:57.428] [Client-B | PID 21420] Requesting lock on 'timeout_resource' (iteration 1/1, timeout=0.50s).
[10:27:57.433] [Client-B | PID 21420] WAITING for lock on 'timeout_resource' (held by 'Client-A' (PID 22204), timeout=0.50s)...
[10:27:57.930] [Client-B | PID 21420] TIMEOUT acquiring lock on 'timeout_resource' after 0.500s (max timeout=0.50s). Ownership NOT granted.
[10:27:57.930] [Client-B | PID 21420] Skipped critical section because lock was NOT granted (status=TIMEOUT, waited=0.500s).

========================================================================
DEMO 3: Non-Owner Unlock Prevention
========================================================================
[10:27:58.722] [Client-A | PID 11276] ACQUIRED lock on 'ownership_resource' (wait_time=0.016s, lock_file='ownership_resource.lock').
[10:27:59.262] [Client-B | PID 22692] UNLOCK DENIED for 'ownership_resource': 'Client-B' (PID 22692) does not own this lock (currently held by 'Client-A' (PID 11276)).
[10:27:59.320] [Client-A | PID 11276] RELEASED lock on 'ownership_resource'.

========================================================================
DEMO 4: Unexpected Process Termination & OS Lock Recovery
========================================================================
[10:27:59.801] [Crashing-Client | PID 22616] ACQUIRED lock on 'crash_recovery_resource' (wait_time=0.016s, lock_file='crash_recovery_resource.lock').
[10:28:00.102] [Crashing-Client | PID 22616] CRASHING unexpectedly while holding lock on 'crash_recovery_resource' (without calling unlock)!
[10:28:00.156] [Coordinator | PID 11276] Crashing-Client terminated with OS exit code 1.
[10:28:00.803] [Client-Recovery | PID 23876] Recovered lock 'crash_recovery_resource' after unexpected termination of previous owner 'Crashing-Client' (PID 22616).
[10:28:00.807] [Client-Recovery | PID 23876] ACQUIRED lock on 'crash_recovery_resource' (wait_time=0.000s, lock_file='crash_recovery_resource.lock').
```

---

## 8. Important Implementation Limitations

- This is a **local OS file-locking demonstration** running on a single machine.
- It is **not** a production-grade distributed coordination service across multiple networked servers.
- It intentionally does **not** implement Raft consensus, leader election, network RPC/gRPC, or distributed quorum replication.
