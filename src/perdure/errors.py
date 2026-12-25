"""Exceptions raised by perdure."""

from __future__ import annotations


class PerdureError(Exception):
    """Base class for every error perdure raises itself."""


class NonRetryable(PerdureError):
    """Raise this inside a task to give up on the job at once.

    The job goes straight to the ``dead`` state, even if it has attempts left.
    Use it for failures that another try cannot fix, such as invalid arguments.
    """


class UnknownTask(PerdureError):
    """A worker claimed a job whose task name is not registered on that worker."""
