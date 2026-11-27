"""
Step 5: Distributed Lock Manager (`lock_manager.py`)
----------------------------------------------------
Implements the core coordination layer:
- `DistributedLockManager`: manages OS-level locks, timeout tracking,
  ownership verification, JSON metadata sidecars, and crash recovery.
- `lock(resource_name, client_id, timeout)`: acquires a mutual-exclusion lock.
- `unlock(resource_name, client_id)`: releases an owned lock and blocks non-owners.
"""

import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from config import DEFAULT_CONFIG, LockServiceConfig
from exceptions import (
    LockAcquisitionError,
    LockOwnershipError,
    LockReleaseError,
    LockStorageError,
)
from os_lock import (
    close_fd_safely,
    open_lock_fd,
    release_os_lock,
    try_acquire_os_lock,
)
from utils import (
    ensure_directories,
    get_lock_file_path,
    get_metadata_file_path,
    log_event,
    sanitize_resource_name,
    utc_timestamp,
)


@dataclass(frozen=True)
class LockResult:
    """Structured result returned by `lock()` and `unlock()` operations."""

    success: bool
    status: str
    resource_name: str
    client_id: str
    wait_time: float
    message: str

    @property
    def acquired(self) -> bool:
        """True when a lock acquisition succeeded."""
        return self.success and self.status == "ACQUIRED"

    @property
    def timed_out(self) -> bool:
        """True when lock acquisition expired without granting ownership."""
        return self.status == "TIMEOUT"

    def __bool__(self) -> bool:
        return self.success


@dataclass
class _HeldLock:
    """Internal record of an OS lock handle held by the current process."""

    resource_name: str
    safe_name: str
    client_id: str
    pid: int
    fd: int
    lock_path: Path
    meta_path: Path
    acquired_at: str


class DistributedLockManager:
    """Coordinates exclusive access to named resources via OS-level file locks."""

    def __init__(self, config: LockServiceConfig = DEFAULT_CONFIG) -> None:
        self.config = config
        self._active_locks: dict[str, _HeldLock] = {}

    def _emit(
        self,
        message: str,
        client_id: str | None = None,
        verbose: bool = True,
    ) -> None:
        log_event(
            message=message,
            client_id=client_id,
            log_file=self.config.service_log_file,
            emit_console=verbose,
        )

    @staticmethod
    def _read_metadata_best_effort(meta_path: Path) -> dict[str, Any] | None:
        """Read lock owner JSON metadata without raising on transient contention."""
        if not meta_path.exists():
            return None
        try:
            with meta_path.open("r", encoding="utf-8") as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else None
        except (OSError, json.JSONDecodeError):
            return None

    def _get_owned_lock_for_current_pid(self, safe_name: str) -> _HeldLock | None:
        """Return active lock only if it belongs to the current OS process.

        On POSIX systems using fork-based multiprocessing, child processes
        inherit `_active_locks` from the parent; ignoring foreign-PID entries
        prevents a child from mistakenly unlocking or reporting a parent's lock.
        """
        held = self._active_locks.get(safe_name)
        if held is not None and held.pid != os.getpid():
            self._active_locks.pop(safe_name, None)
            return None
        return held

    @staticmethod
    def _write_metadata(meta_path: Path, payload: dict[str, Any]) -> None:
        """Write lock owner metadata atomically to the JSON sidecar file."""
        tmp_path = meta_path.with_name(f".{meta_path.name}.{os.getpid()}.tmp")
        try:
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(payload, fh, indent=2)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, meta_path)
        except OSError as exc:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            raise LockStorageError(
                f"Failed to write lock metadata '{meta_path}': {exc}"
            ) from exc

    @staticmethod
    def _remove_metadata(meta_path: Path) -> None:
        """Remove the JSON metadata sidecar file when releasing a lock."""
        try:
            if meta_path.exists():
                meta_path.unlink()
        except OSError as exc:
            raise LockStorageError(
                f"Failed to remove lock metadata '{meta_path}': {exc}"
            ) from exc

    def lock(
        self,
        resource_name: str,
        client_id: str,
        timeout: float | None = None,
        verbose: bool = True,
    ) -> LockResult:
        """Attempt to acquire an exclusive OS-level lock for `resource_name`.

        Parameters
        ----------
        resource_name:
            Logical name of the shared resource to lock.
        client_id:
            Identifier of the client requesting ownership.
        timeout:
            Maximum wait duration in seconds. Defaults to `config.default_timeout`.
        verbose:
            Whether to print status logs to stdout.
        """
        if not isinstance(client_id, str) or not client_id.strip():
            raise LockAcquisitionError("client_id must be a non-empty string.")
        try:
            safe_name = sanitize_resource_name(resource_name)
        except ValueError as exc:
            raise LockAcquisitionError(str(exc)) from exc

        effective_timeout = (
            self.config.default_timeout if timeout is None else float(timeout)
        )
        if effective_timeout < 0:
            raise LockAcquisitionError("timeout must be greater than or equal to 0.")

        try:
            ensure_directories(self.config)
        except LockStorageError as exc:
            raise LockAcquisitionError(str(exc)) from exc
        lock_path = get_lock_file_path(resource_name, self.config.locks_dir)
        meta_path = get_metadata_file_path(resource_name, self.config.locks_dir)

        start_time = time.monotonic()
        logged_waiting = False
        last_wait_log = start_time

        while True:
            fd: int | None = None
            try:
                fd = open_lock_fd(lock_path, self.config.lock_bytes)
                acquired = try_acquire_os_lock(fd, self.config.lock_bytes)
            except LockStorageError as exc:
                close_fd_safely(fd)
                self._emit(f"ERROR opening lock for '{resource_name}': {exc}", client_id, verbose)
                raise LockAcquisitionError(str(exc)) from exc
            except LockAcquisitionError as exc:
                close_fd_safely(fd)
                self._emit(f"ERROR acquiring lock for '{resource_name}': {exc}", client_id, verbose)
                raise

            if acquired:
                stale_meta = self._read_metadata_best_effort(meta_path)
                if stale_meta is not None:
                    self._emit(
                        f"Recovered lock '{resource_name}' after unexpected termination "
                        f"of previous owner '{stale_meta.get('client_id')}' "
                        f"(PID {stale_meta.get('pid')}).",
                        client_id,
                        verbose,
                    )

                acquired_at = utc_timestamp()
                metadata = {
                    "resource_name": resource_name,
                    "safe_resource_name": safe_name,
                    "client_id": client_id,
                    "pid": os.getpid(),
                    "acquired_at": acquired_at,
                    "lock_file": str(lock_path),
                }
                try:
                    self._write_metadata(meta_path, metadata)
                except LockStorageError as exc:
                    try:
                        release_os_lock(fd, self.config.lock_bytes)
                    finally:
                        close_fd_safely(fd)
                    raise LockAcquisitionError(str(exc)) from exc

                self._active_locks[safe_name] = _HeldLock(
                    resource_name=resource_name,
                    safe_name=safe_name,
                    client_id=client_id,
                    pid=os.getpid(),
                    fd=fd,
                    lock_path=lock_path,
                    meta_path=meta_path,
                    acquired_at=acquired_at,
                )

                wait_time = round(time.monotonic() - start_time, 4)
                msg = (
                    f"ACQUIRED lock on '{resource_name}' "
                    f"(wait_time={wait_time:.3f}s, lock_file='{lock_path.name}')."
                )
                self._emit(msg, client_id, verbose)
                return LockResult(
                    success=True,
                    status="ACQUIRED",
                    resource_name=resource_name,
                    client_id=client_id,
                    wait_time=wait_time,
                    message=msg,
                )

            # Lock is currently held by another handle/process; release temporary fd immediately.
            close_fd_safely(fd)
            elapsed = time.monotonic() - start_time

            if not logged_waiting:
                holder = self._read_metadata_best_effort(meta_path)
                holder_desc = (
                    f"held by '{holder.get('client_id')}' (PID {holder.get('pid')})"
                    if holder
                    else "held by another process"
                )
                self._emit(
                    f"WAITING for lock on '{resource_name}' ({holder_desc}, "
                    f"timeout={effective_timeout:.2f}s)...",
                    client_id,
                    verbose,
                )
                logged_waiting = True
                last_wait_log = time.monotonic()
            elif time.monotonic() - last_wait_log >= 1.0:
                self._emit(
                    f"Still WAITING for lock on '{resource_name}' "
                    f"({elapsed:.2f}s / {effective_timeout:.2f}s elapsed)...",
                    client_id,
                    verbose,
                )
                last_wait_log = time.monotonic()

            if elapsed >= effective_timeout:
                wait_time = round(elapsed, 4)
                msg = (
                    f"TIMEOUT acquiring lock on '{resource_name}' after "
                    f"{wait_time:.3f}s (max timeout={effective_timeout:.2f}s). "
                    f"Ownership NOT granted."
                )
                self._emit(msg, client_id, verbose)
                return LockResult(
                    success=False,
                    status="TIMEOUT",
                    resource_name=resource_name,
                    client_id=client_id,
                    wait_time=wait_time,
                    message=msg,
                )

            remaining = effective_timeout - elapsed
            time.sleep(min(self.config.poll_interval, max(0.0, remaining)))

    def unlock(
        self,
        resource_name: str,
        client_id: str,
        raise_on_error: bool = False,
        verbose: bool = True,
    ) -> LockResult:
        """Release the OS-level lock for `resource_name` if owned by `client_id`.

        Non-owner clients are strictly prevented from releasing another client's lock.
        """
        if not isinstance(client_id, str) or not client_id.strip():
            msg = "client_id must be a non-empty string."
            if raise_on_error:
                raise LockReleaseError(msg)
            return LockResult(
                success=False,
                status="ERROR",
                resource_name=resource_name,
                client_id=str(client_id),
                wait_time=0.0,
                message=msg,
            )

        try:
            safe_name = sanitize_resource_name(resource_name)
        except ValueError as exc:
            if raise_on_error:
                raise LockReleaseError(str(exc)) from exc
            return LockResult(
                success=False,
                status="ERROR",
                resource_name=resource_name,
                client_id=client_id,
                wait_time=0.0,
                message=str(exc),
            )

        held = self._get_owned_lock_for_current_pid(safe_name)
        if held is not None:
            if held.client_id != client_id:
                msg = (
                    f"UNLOCK DENIED for '{resource_name}': lock is owned by "
                    f"'{held.client_id}' (PID {held.pid}), not '{client_id}'."
                )
                self._emit(msg, client_id, verbose)
                if raise_on_error:
                    raise LockOwnershipError(msg)
                return LockResult(
                    success=False,
                    status="UNAUTHORIZED",
                    resource_name=resource_name,
                    client_id=client_id,
                    wait_time=0.0,
                    message=msg,
                )

            try:
                self._remove_metadata(held.meta_path)
                release_os_lock(held.fd, self.config.lock_bytes)
            finally:
                close_fd_safely(held.fd)
                self._active_locks.pop(safe_name, None)

            msg = f"RELEASED lock on '{resource_name}'."
            self._emit(msg, client_id, verbose)
            return LockResult(
                success=True,
                status="RELEASED",
                resource_name=resource_name,
                client_id=client_id,
                wait_time=0.0,
                message=msg,
            )

        # Not in this process's active lock table: check if another process holds it.
        lock_path = get_lock_file_path(resource_name, self.config.locks_dir)
        meta_path = get_metadata_file_path(resource_name, self.config.locks_dir)

        if self.is_locked(resource_name):
            owner = self._read_metadata_best_effort(meta_path)
            owner_desc = (
                f"'{owner.get('client_id')}' (PID {owner.get('pid')})"
                if owner
                else "another process"
            )
            msg = (
                f"UNLOCK DENIED for '{resource_name}': '{client_id}' (PID {os.getpid()}) "
                f"does not own this lock (currently held by {owner_desc})."
            )
            self._emit(msg, client_id, verbose)
            if raise_on_error:
                raise LockOwnershipError(msg)
            return LockResult(
                success=False,
                status="UNAUTHORIZED",
                resource_name=resource_name,
                client_id=client_id,
                wait_time=0.0,
                message=msg,
            )

        msg = (
            f"UNLOCK FAILED for '{resource_name}': lock is not currently held "
            f"(requested by '{client_id}')."
        )
        self._emit(msg, client_id, verbose)
        if raise_on_error:
            raise LockReleaseError(msg)
        return LockResult(
            success=False,
            status="NOT_LOCKED",
            resource_name=resource_name,
            client_id=client_id,
            wait_time=0.0,
            message=msg,
        )

    def is_locked(self, resource_name: str) -> bool:
        """Check at the OS level whether `resource_name` is currently locked."""
        safe_name = sanitize_resource_name(resource_name)
        if self._get_owned_lock_for_current_pid(safe_name) is not None:
            return True

        lock_path = get_lock_file_path(resource_name, self.config.locks_dir)
        if not lock_path.exists():
            return False

        fd: int | None = None
        try:
            fd = open_lock_fd(lock_path, self.config.lock_bytes)
            acquired = try_acquire_os_lock(fd, self.config.lock_bytes)
            if acquired:
                release_os_lock(fd, self.config.lock_bytes)
                return False
            return True
        except LockStorageError:
            return False
        finally:
            close_fd_safely(fd)

    def get_lock_owner(self, resource_name: str) -> dict[str, Any] | None:
        """Return active owner metadata if the lock is currently held, else None."""
        if not self.is_locked(resource_name):
            return None
        meta_path = get_metadata_file_path(resource_name, self.config.locks_dir)
        return self._read_metadata_best_effort(meta_path)

    def release_all_owned(self, verbose: bool = False) -> None:
        """Release all locks currently held by this process (for cleanup)."""
        current_pid = os.getpid()
        for held in list(self._active_locks.values()):
            if held.pid != current_pid:
                self._active_locks.pop(held.safe_name, None)
                continue
            try:
                self.unlock(
                    held.resource_name,
                    held.client_id,
                    raise_on_error=False,
                    verbose=verbose,
                )
            except Exception:
                close_fd_safely(held.fd)
                self._active_locks.pop(held.safe_name, None)


DEFAULT_LOCK_MANAGER = DistributedLockManager(DEFAULT_CONFIG)
_MANAGERS_BY_BASE: dict[tuple[Path, Path], DistributedLockManager] = {
    (DEFAULT_CONFIG.locks_dir.resolve(), DEFAULT_CONFIG.service_log_file.resolve()): DEFAULT_LOCK_MANAGER
}


def get_lock_manager(config: LockServiceConfig | None = None) -> DistributedLockManager:
    """Return a cached DistributedLockManager for the given configuration."""
    if config is None:
        return DEFAULT_LOCK_MANAGER
    key = (config.locks_dir.resolve(), config.service_log_file.resolve())
    manager = _MANAGERS_BY_BASE.get(key)
    if manager is None:
        manager = DistributedLockManager(config)
        _MANAGERS_BY_BASE[key] = manager
    return manager


def lock(
    resource_name: str,
    client_id: str,
    timeout: float | None = None,
    config: LockServiceConfig | None = None,
    verbose: bool = True,
) -> LockResult:
    """Module-level lock() API using the default or configured LockManager."""
    return get_lock_manager(config).lock(
        resource_name=resource_name,
        client_id=client_id,
        timeout=timeout,
        verbose=verbose,
    )


def unlock(
    resource_name: str,
    client_id: str,
    config: LockServiceConfig | None = None,
    raise_on_error: bool = False,
    verbose: bool = True,
) -> LockResult:
    """Module-level unlock() API using the default or configured LockManager."""
    return get_lock_manager(config).unlock(
        resource_name=resource_name,
        client_id=client_id,
        raise_on_error=raise_on_error,
        verbose=verbose,
    )
