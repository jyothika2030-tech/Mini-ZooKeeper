"""
Step 2: Custom Exceptions (`exceptions.py`)
-------------------------------------------
Defines meaningful domain exceptions for lock acquisition, release,
ownership validation, filesystem storage, and shared resource errors.
"""


class LockServiceError(Exception):
    """Base exception for all Distributed Lock Service errors."""


class LockAcquisitionError(LockServiceError):
    """Raised when acquiring an OS-level lock fails due to invalid input or I/O error."""


class LockReleaseError(LockServiceError):
    """Raised when releasing a lock fails."""


class LockOwnershipError(LockReleaseError):
    """Raised when a non-owner client attempts to release another client's lock."""


class LockStorageError(LockServiceError):
    """Raised when lock files, directories, or JSON/CSV metadata cannot be accessed."""


class ResourceAccessError(LockServiceError):
    """Raised when reading or updating the shared CSV/JSON resource fails."""
