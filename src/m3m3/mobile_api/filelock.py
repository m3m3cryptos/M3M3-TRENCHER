"""Compatibility imports for the mobile state lock."""
from m3m3.core.interprocess_lock_v1 import InterProcessLock, LockTimeout

__all__ = ["InterProcessLock", "LockTimeout"]
