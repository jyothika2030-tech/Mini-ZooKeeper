"""
Step 4: Operating-System-Level File Locking (`os_lock.py`)
----------------------------------------------------------
Wraps native OS file locking primitives:
- Windows: `msvcrt.locking` (mandatory byte-range locking on an open fd)
- POSIX (Linux/macOS): `fcntl.flock` (advisory exclusive file locking)

No boolean flags or simple file-existence checks are used for locking.
Because locks are bound to OS file descriptors, if a process crashes
unexpectedly, the kernel automatically closes the descriptor and releases
the lock.
"""

import errno
import os
from pathlib import Path

from exceptions import LockAcquisitionError, LockReleaseError, LockStorageError

if os.name == "nt":
    import msvcrt
else:
    import fcntl


_WINDOWS_LOCK_CONFLICT_WINERRORS = {32, 33}  # ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION
_CONFLICT_ERRNOS = {
    errno.EACCES,
    errno.EAGAIN,
    getattr(errno, "EWOULDBLOCK", errno.EAGAIN),
    getattr(errno, "EDEADLK", errno.EACCES),
}


def open_lock_fd(lock_file: Path, lock_bytes: int = 1) -> int:
    """Open (or create) the dedicated lock file and return its OS file descriptor."""
    try:
        lock_file.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_RDWR | os.O_CREAT
        fd = os.open(str(lock_file), flags, 0o666)
    except OSError as exc:
        raise LockStorageError(
            f"Unable to open lock file '{lock_file}': {exc}"
        ) from exc

    try:
        if os.fstat(fd).st_size < lock_bytes:
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, b"\x00" * lock_bytes)
        return fd
    except OSError as exc:
        close_fd_safely(fd)
        raise LockStorageError(
            f"Unable to initialize lock file '{lock_file}': {exc}"
        ) from exc


def try_acquire_os_lock(fd: int, lock_bytes: int = 1) -> bool:
    """Attempt a non-blocking OS-level exclusive lock on `fd`.

    Returns True if the lock was acquired, False if another handle currently
    holds the lock, or raises LockAcquisitionError on unexpected OS errors.
    """
    try:
        if os.name == "nt":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, lock_bytes)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError as exc:
        winerror = getattr(exc, "winerror", None)
        if exc.errno in _CONFLICT_ERRNOS or winerror in _WINDOWS_LOCK_CONFLICT_WINERRORS:
            return False
        raise LockAcquisitionError(
            f"OS file lock acquisition failed unexpectedly: {exc}"
        ) from exc


def release_os_lock(fd: int, lock_bytes: int = 1) -> None:
    """Release an OS-level exclusive lock held on `fd`."""
    try:
        if os.name == "nt":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, lock_bytes)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError as exc:
        raise LockReleaseError(
            f"OS file lock release failed: {exc}"
        ) from exc


def close_fd_safely(fd: int | None) -> None:
    """Close a file descriptor if valid, ignoring already-closed errors."""
    if fd is None:
        return
    try:
        os.close(fd)
    except OSError:
        pass
