"""Executes a DAG: schedules independent tasks in parallel by topological
layer, applies retry/backoff and per-attempt timeouts, and propagates
failure downstream (a task whose dependency failed or was skipped is
itself marked SKIPPED, never invoked).
"""
from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from typing import Callable, Optional

from .dag import DAG
from .task import Task, TaskStatus, format_exception

# Called as on_update(dag) after every task status change, from whichever
# worker thread caused the change. Must be safe to call concurrently.
StatusCallback = Callable[[DAG], None]


class ExecutionResult:
    def __init__(self, dag: DAG):
        self.dag = dag

    @property
    def success(self) -> bool:
        return all(t.status == TaskStatus.SUCCESS for t in self.dag.tasks.values())

    def summary(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for t in self.dag.tasks.values():
            counts[t.status.value] = counts.get(t.status.value, 0) + 1
        return counts


class DAGExecutor:
    def __init__(self, dag: DAG, max_workers: int = 4, on_update: Optional[StatusCallback] = None):
        self.dag = dag
        self.max_workers = max_workers
        self.on_update = on_update
        self._lock = threading.Lock()

    def _emit(self) -> None:
        if self.on_update is not None:
            self.on_update(self.dag)

    def run(self) -> ExecutionResult:
        self.dag.validate()
        self.dag.reset()
        layers = self.dag.execution_layers()
        self._emit()

        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            for layer in layers:
                # A task only actually executes if every dependency
                # SUCCEEDED. If any dependency FAILED/SKIPPED/TIMED_OUT,
                # this task is marked SKIPPED without running — that's
                # failure propagation. Independent tasks within the same
                # layer are submitted together and run concurrently.
                futures = []
                for name in layer:
                    task = self.dag.tasks[name]
                    if self._blocked_by_upstream(task):
                        task.status = TaskStatus.SKIPPED
                        task.error = "skipped: upstream dependency did not succeed"
                        self._emit()
                        continue
                    futures.append(pool.submit(self._run_task_with_policy, task))
                for f in futures:
                    f.result()  # propagate unexpected executor-internal errors

        return ExecutionResult(self.dag)

    def _blocked_by_upstream(self, task: Task) -> bool:
        for dep_name in task.depends_on:
            dep = self.dag.tasks[dep_name]
            if dep.status != TaskStatus.SUCCESS:
                return True
        return False

    def _run_task_with_policy(self, task: Task) -> None:
        """Runs one task's function with retry + exponential backoff and
        an optional per-attempt timeout, updating its status as it goes.
        """
        task.status = TaskStatus.RUNNING
        task.started_at = time.monotonic()
        self._emit()

        max_attempts = task.retries + 1
        last_error: Optional[str] = None
        timed_out = False

        for attempt in range(1, max_attempts + 1):
            task.attempts = attempt
            self._emit()
            try:
                if task.timeout is not None:
                    ok, err, was_timeout = self._run_with_timeout(task)
                else:
                    task.run_once()
                    ok, err, was_timeout = True, None, False

                if ok:
                    task.status = TaskStatus.SUCCESS
                    task.finished_at = time.monotonic()
                    self._emit()
                    return

                last_error = err
                timed_out = was_timeout

            except Exception as exc:  # noqa: BLE001 - deliberately broad: any task failure
                last_error = format_exception(exc)
                timed_out = False

            if attempt < max_attempts:
                backoff = task.backoff_base * (2 ** (attempt - 1))
                time.sleep(backoff)

        task.status = TaskStatus.TIMED_OUT if timed_out else TaskStatus.FAILED
        task.error = last_error
        task.finished_at = time.monotonic()
        self._emit()

    def _run_with_timeout(self, task: Task) -> tuple[bool, Optional[str], bool]:
        """Runs task.func in a helper thread and waits up to task.timeout
        seconds. Returns (success, error_message, was_timeout).

        Caveat (documented in Task): Python threads can't be forcibly
        killed, so on timeout the underlying call may keep running in
        the background even though the executor stops waiting on it and
        moves the DAG forward. Tasks that need true cancellation should
        poll a cooperative flag; that's outside this harness's scope.
        """
        outcome: dict[str, object] = {}

        def target():
            try:
                task.run_once()
                outcome["ok"] = True
            except Exception as exc:  # noqa: BLE001
                outcome["ok"] = False
                outcome["error"] = format_exception(exc)

        t = threading.Thread(target=target, daemon=True)
        t.start()
        t.join(timeout=task.timeout)

        if t.is_alive():
            return False, f"timed out after {task.timeout}s", True
        if outcome.get("ok"):
            return True, None, False
        return False, str(outcome.get("error", "unknown error")), False
