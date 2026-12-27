"""Exceptions raised by the library."""


class JobForgeError(Exception):
    """Base class for every error this library raises itself."""


class PermanentFailure(JobForgeError):
    """Raise this in a handler when trying again cannot help. The job goes straight to dead."""


class LeaseLost(JobForgeError):
    """The job now belongs to another worker, so this one must stop working on it."""
