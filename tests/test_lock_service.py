"""
Step 9: Automated Test Suite (`tests/test_lock_service.py`)
-----------------------------------------------------------
Covers all verification scenarios required in Section 12:
1. Successful lock acquisition
2. Lock release
3. Two processes competing for the same lock
4. Timeout behavior
5. Invalid unlock requests (same-process and cross-process)
6. Mutual exclusion verification (JSON counter + CSV non-overlapping timestamps)
7. Error handling and unexpected process termination recovery
"""

from multiprocessing import Process, Queue
from pathlib import Path
import json
import shutil
import sys
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from client import run_client_worker, run_crashing_client
from config import LockServiceConfig
from exceptions import LockAcquisitionError, LockOwnershipError, LockReleaseError
from lock_manager import DistributedLockManager, _HeldLock, lock, unlock
from main import parse_args, should_run_server
from resource_store import (
    read_operation_history,
    read_shared_state,
    reset_shared_store,
    verify_no_overlapping_critical_sections,
)
from web_server import create_http_server


def _hold_lock_in_child(
    resource_name: str,
    client_id: str,
    hold_seconds: float,
    config: LockServiceConfig,
    ready_queue: Queue,
) -> None:
    """Child process helper that holds a lock for `hold_seconds` then unlocks."""
    res = lock(resource_name, client_id, timeout=3.0, config=config, verbose=False)
    ready_queue.put(res.acquired)
    if res.acquired:
        time.sleep(hold_seconds)
        unlock(resource_name, client_id, config=config, verbose=False)


def _cross_process_unlock_attempt(
    resource_name: str,
    client_id: str,
    config: LockServiceConfig,
    out_queue: Queue,
) -> None:
    """Child process helper that attempts an unauthorized unlock."""
    res = unlock(resource_name, client_id, config=config, raise_on_error=False, verbose=False)
    out_queue.put((res.success, res.status, res.message))


class TestDistributedLockService(unittest.TestCase):
    """Test cases for OS-level file locking and multiprocessing coordination."""

    def setUp(self) -> None:
        self.temp_dir = Path(tempfile.mkdtemp(prefix="mini_zk_test_"))
        self.config = LockServiceConfig(
            base_dir=self.temp_dir,
            locks_dir=self.temp_dir / "locks",
            data_dir=self.temp_dir / "data",
            logs_dir=self.temp_dir / "logs",
            shared_json_file=self.temp_dir / "data" / "shared_resource.json",
            operations_csv_file=self.temp_dir / "data" / "operations_log.csv",
            service_log_file=self.temp_dir / "logs" / "lock_service.log",
            default_timeout=2.0,
            poll_interval=0.05,
        )
        self.manager = DistributedLockManager(self.config)
        reset_shared_store("test_resource", self.config)

    def tearDown(self) -> None:
        self.manager.release_all_owned(verbose=False)
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_successful_lock_acquisition(self) -> None:
        result = self.manager.lock("test_resource", "Client-A", timeout=1.0, verbose=False)
        self.assertTrue(result.success)
        self.assertTrue(result.acquired)
        self.assertEqual(result.status, "ACQUIRED")
        self.assertTrue(self.manager.is_locked("test_resource"))

        owner = self.manager.get_lock_owner("test_resource")
        self.assertIsNotNone(owner)
        self.assertEqual(owner["client_id"], "Client-A")

        lock_file = self.config.locks_dir / "test_resource.lock"
        self.assertTrue(lock_file.exists())

    def test_lock_release(self) -> None:
        acq = self.manager.lock("test_resource", "Client-A", timeout=1.0, verbose=False)
        self.assertTrue(acq.acquired)

        rel = self.manager.unlock("test_resource", "Client-A", verbose=False)
        self.assertTrue(rel.success)
        self.assertEqual(rel.status, "RELEASED")
        self.assertFalse(self.manager.is_locked("test_resource"))
        self.assertIsNone(self.manager.get_lock_owner("test_resource"))

        # Another client should now be able to acquire immediately.
        acq_b = self.manager.lock("test_resource", "Client-B", timeout=0.5, verbose=False)
        self.assertTrue(acq_b.acquired)
        self.manager.unlock("test_resource", "Client-B", verbose=False)

    def test_timeout_behavior_does_not_grant_ownership(self) -> None:
        ready_q: Queue = Queue()
        holder = Process(
            target=_hold_lock_in_child,
            args=("timeout_res", "Client-A", 1.1, self.config, ready_q),
        )
        holder.start()
        self.assertTrue(ready_q.get(timeout=3.0))

        start = time.monotonic()
        res_b = self.manager.lock("timeout_res", "Client-B", timeout=0.35, verbose=False)
        elapsed = time.monotonic() - start

        self.assertFalse(res_b.success)
        self.assertFalse(res_b.acquired)
        self.assertTrue(res_b.timed_out)
        self.assertEqual(res_b.status, "TIMEOUT")
        self.assertGreaterEqual(elapsed, 0.30)

        # Ownership must NOT be granted to Client-B.
        owner = self.manager.get_lock_owner("timeout_res")
        self.assertIsNotNone(owner)
        self.assertEqual(owner["client_id"], "Client-A")

        holder.join(timeout=5.0)
        self.assertEqual(holder.exitcode, 0)

    def test_invalid_unlock_requests_same_and_cross_process(self) -> None:
        # Unlocking a lock that is not held anywhere
        not_held = self.manager.unlock("idle_res", "Client-A", verbose=False)
        self.assertFalse(not_held.success)
        self.assertEqual(not_held.status, "NOT_LOCKED")
        with self.assertRaises(LockReleaseError):
            self.manager.unlock("idle_res", "Client-A", raise_on_error=True, verbose=False)

        # Client-A acquires the lock
        acq = self.manager.lock("owned_res", "Client-A", timeout=1.0, verbose=False)
        self.assertTrue(acq.acquired)

        # Same-process non-owner unlock attempt
        denied = self.manager.unlock("owned_res", "Client-B", verbose=False)
        self.assertFalse(denied.success)
        self.assertEqual(denied.status, "UNAUTHORIZED")
        with self.assertRaises(LockOwnershipError):
            self.manager.unlock("owned_res", "Client-B", raise_on_error=True, verbose=False)

        # Cross-process non-owner unlock attempt
        out_q: Queue = Queue()
        rogue = Process(
            target=_cross_process_unlock_attempt,
            args=("owned_res", "Client-B", self.config, out_q),
        )
        rogue.start()
        rogue.join(timeout=5.0)
        rogue_success, rogue_status, _ = out_q.get(timeout=2.0)
        self.assertFalse(rogue_success)
        self.assertEqual(rogue_status, "UNAUTHORIZED")

        # Client-A still owns the lock and can release it cleanly
        self.assertTrue(self.manager.is_locked("owned_res"))
        rel = self.manager.unlock("owned_res", "Client-A", verbose=False)
        self.assertTrue(rel.success)

    def test_two_processes_competing_and_mutual_exclusion(self) -> None:
        resource = "shared_counter"
        reset_shared_store(resource_name=resource, config=self.config)

        results_q: Queue = Queue()
        proc_a = Process(
            target=run_client_worker,
            kwargs={
                "client_id": "Client-A",
                "resource_name": resource,
                "timeout": 5.0,
                "hold_duration": 0.25,
                "iterations": 2,
                "start_delay": 0.0,
                "config": self.config,
                "result_queue": results_q,
                "verbose": False,
            },
        )
        proc_b = Process(
            target=run_client_worker,
            kwargs={
                "client_id": "Client-B",
                "resource_name": resource,
                "timeout": 5.0,
                "hold_duration": 0.25,
                "iterations": 2,
                "start_delay": 0.05,
                "config": self.config,
                "result_queue": results_q,
                "verbose": False,
            },
        )

        proc_a.start()
        proc_b.start()
        proc_a.join(timeout=10.0)
        proc_b.join(timeout=10.0)

        self.assertEqual(proc_a.exitcode, 0)
        self.assertEqual(proc_b.exitcode, 0)

        summaries = [results_q.get(timeout=2.0), results_q.get(timeout=2.0)]
        for summary in summaries:
            self.assertEqual(summary["acquired_count"], 2)
            self.assertEqual(summary["timeout_count"], 0)
            self.assertEqual(summary["error_count"], 0)

        # Verify JSON counter reflects all 4 sequential updates (no lost updates).
        state = read_shared_state(self.config)
        self.assertEqual(state["counter"], 4)
        self.assertEqual(state["operations_completed"], 4)

        # Verify CSV critical-section timestamps do not overlap.
        rows = read_operation_history(self.config)
        self.assertEqual(len(rows), 4)
        ok_no_overlap, conflicts = verify_no_overlapping_critical_sections(rows)
        self.assertTrue(ok_no_overlap, msg=f"Detected critical section overlap: {conflicts}")

    def test_unexpected_process_termination_releases_os_lock(self) -> None:
        resource = "crash_res"
        crasher = Process(
            target=run_crashing_client,
            kwargs={
                "client_id": "Crash-Client",
                "resource_name": resource,
                "timeout": 2.0,
                "hold_before_crash": 0.15,
                "config": self.config,
                "verbose": False,
            },
        )
        crasher.start()
        crasher.join(timeout=5.0)
        self.assertEqual(crasher.exitcode, 1)

        # Even though unlock() was never called, OS closed the fd and released the lock.
        recovered = self.manager.lock(resource, "Survivor-Client", timeout=1.0, verbose=False)
        self.assertTrue(recovered.acquired)
        rel = self.manager.unlock(resource, "Survivor-Client", verbose=False)
        self.assertTrue(rel.success)

    def test_input_and_module_level_api_validation(self) -> None:
        with self.assertRaises(LockAcquisitionError):
            lock("", "Client-A", timeout=1.0, config=self.config, verbose=False)
        with self.assertRaises(LockAcquisitionError):
            lock("valid_res", "", timeout=1.0, config=self.config, verbose=False)
        with self.assertRaises(LockAcquisitionError):
            lock("valid_res", "Client-A", timeout=-1.0, config=self.config, verbose=False)

        # Verify module-level lock/unlock share cached manager per config.
        acq = lock("module_res", "Client-A", timeout=1.0, config=self.config, verbose=False)
        self.assertTrue(acq.acquired)
        rel = unlock("module_res", "Client-A", config=self.config, verbose=False)
        self.assertTrue(rel.success)

    def test_file_storage_error_handling(self) -> None:
        blocking_file = self.temp_dir / "not_a_directory"
        blocking_file.write_text("occupied", encoding="utf-8")
        broken_config = LockServiceConfig(
            base_dir=self.temp_dir,
            locks_dir=blocking_file,
            data_dir=self.temp_dir / "data",
            logs_dir=self.temp_dir / "logs",
            shared_json_file=self.temp_dir / "data" / "shared_resource.json",
            operations_csv_file=self.temp_dir / "data" / "operations_log.csv",
            service_log_file=self.temp_dir / "logs" / "lock_service.log",
        )
        broken_manager = DistributedLockManager(broken_config)
        with self.assertRaises(LockAcquisitionError):
            broken_manager.lock("res", "Client-A", timeout=0.5, verbose=False)

    def test_foreign_pid_active_lock_is_ignored(self) -> None:
        fake_path = self.config.locks_dir / "inherited_res.lock"
        fake_meta = self.config.locks_dir / "inherited_res.meta.json"
        self.manager._active_locks["inherited_res"] = _HeldLock(
            resource_name="inherited_res",
            safe_name="inherited_res",
            client_id="Parent-Client",
            pid=-99999,
            fd=-1,
            lock_path=fake_path,
            meta_path=fake_meta,
            acquired_at="2026-01-01T00:00:00.000+00:00",
        )
        self.assertFalse(self.manager.is_locked("inherited_res"))
        res = self.manager.unlock("inherited_res", "Parent-Client", verbose=False)
        self.assertFalse(res.success)
        self.assertEqual(res.status, "NOT_LOCKED")

    def test_main_server_mode_detection(self) -> None:
        self.assertFalse(should_run_server(parse_args([]), {}))
        self.assertTrue(should_run_server(parse_args([]), {"PORT": "10000"}))
        self.assertTrue(should_run_server(parse_args(["--serve"]), {}))
        self.assertFalse(should_run_server(parse_args(["--demo", "mutex"]), {"PORT": "10000"}))

    def test_web_server_endpoints_and_lock_lifecycle(self) -> None:
        server = create_http_server(host="127.0.0.1", port=0, config=self.config)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{port}"

        def _request(method: str, path: str, payload: dict | None = None) -> tuple[int, dict | str]:
            data = json.dumps(payload).encode("utf-8") if payload is not None else None
            headers = {"Content-Type": "application/json"} if payload is not None else {}
            req = Request(f"{base_url}{path}", data=data, headers=headers, method=method)
            try:
                with urlopen(req, timeout=5) as resp:
                    raw = resp.read().decode("utf-8")
                    ctype = resp.headers.get("Content-Type", "")
                    return resp.status, (json.loads(raw) if "application/json" in ctype else raw)
            except HTTPError as exc:
                raw = exc.read().decode("utf-8")
                return exc.code, json.loads(raw)

        try:
            code, health = _request("GET", "/health")
            self.assertEqual(code, 200)
            self.assertEqual(health["status"], "ok")

            code, html_body = _request("GET", "/")
            self.assertEqual(code, 200)
            self.assertIn("Mini ZooKeeper", html_body)

            code, status_data = _request("GET", "/api/status")
            self.assertEqual(code, 200)
            self.assertEqual(status_data["service"], "mini-zookeeper")

            code, acq = _request(
                "POST",
                "/api/lock",
                {"resource_name": "web_res", "client_id": "Web-A", "timeout": 1.0},
            )
            self.assertEqual(code, 200)
            self.assertTrue(acq["success"])
            self.assertEqual(acq["status"], "ACQUIRED")

            code, denied = _request(
                "POST",
                "/api/unlock",
                {"resource_name": "web_res", "client_id": "Web-B"},
            )
            self.assertEqual(code, 403)
            self.assertEqual(denied["status"], "UNAUTHORIZED")

            code, rel = _request(
                "POST",
                "/api/unlock",
                {"resource_name": "web_res", "client_id": "Web-A"},
            )
            self.assertEqual(code, 200)
            self.assertEqual(rel["status"], "RELEASED")

            code, reset = _request("POST", "/api/reset", {"resource_name": "web_res"})
            self.assertEqual(code, 200)
            self.assertTrue(reset["success"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
