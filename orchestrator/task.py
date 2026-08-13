"""Task definition and status tracking for the DAG orchestrator."""
from __future__ import annotations

import time
import traceback
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Optional


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"   # a dependency failed/was skipped, so this never ran
    TIMED_OUT = "timed_out"


@dataclass
class Task:
    """A single unit of work in the DAG.

    Parameters
    ----------
    name:
        Unique identifier for this task within its DAG.
    func:
        Callable executed when the task runs. Receives no arguments by
        default; use ``functools.partial`` or a closure if it needs
        inputs from elsewhere.
    depends_on:
        Names of tasks that must SUCCEED before this task is eligible
        to run. If any of them end up FAILED or SKIPPED, this task is
        marked SKIPPED without ever being invoked (failure propagation).
    retries:
        Number of *additional* attempts after the first failure before
        the task is marked FAILED. ``retries=2`` means up to 3 total
        attempts.
    backoff_base:
        Base seconds for exponential backoff between retries:
        attempt N waits ``backoff_base * (2 ** (N-1))`` seconds before
        retrying (N is 1-indexed retry count).
    timeout:
        Wall-clock seconds allowed per attempt. ``None`` means no limit.
        Note: Python cannot forcibly kill a running thread, so a timed
        out task's underlying call may keep running in the background;
        the orchestrator stops *waiting* on it and marks it TIMED_OUT /
        FAILED so downstream scheduling can proceed. Write tasks that
        respect timeouts cooperatively (e.g. check a cancellation flag)
        if this matters for your workload.
    """

    name: str
    func: Callable[[], Any]
    depends_on: list[str] = field(default_factory=list)
    retries: int = 0
    backoff_base: float = 1.0
    timeout: Optional[float] = None

    # --- runtime state, populated by the executor, not the caller ---
    status: TaskStatus = field(default=TaskStatus.PENDING, compare=False)
    attempts: int = field(default=0, compare=False)
    error: Optional[str] = field(default=None, compare=False)
    result: Any = field(default=None, compare=False)
    started_at: Optional[float] = field(default=None, compare=False)
    finished_at: Optional[float] = field(default=None, compare=False)

    def duration(self) -> Optional[float]:
        if self.started_at is None or self.finished_at is None:
            return None
        return self.finished_at - self.started_at

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "depends_on": list(self.depends_on),
            "status": self.status.value,
            "attempts": self.attempts,
            "error": self.error,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration": self.duration(),
            "retries": self.retries,
            "timeout": self.timeout,
        }

    def run_once(self) -> None:
        """Execute the task's function exactly once, recording outcome.

        Raises whatever ``func`` raises; the executor is responsible for
        catching it, applying retry/backoff policy, and updating status.
        """
        self.result = self.func()


def format_exception(exc: BaseException) -> str:
    return "".join(traceback.format_exception_only(type(exc), exc)).strip()
