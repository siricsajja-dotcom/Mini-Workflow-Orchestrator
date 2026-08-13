"""DAG container: task registry, validation, and topological layering."""
from __future__ import annotations

from typing import Iterable

from .task import Task


class DAGValidationError(ValueError):
    """Raised for cycles, missing dependencies, or duplicate task names."""


class DAG:
    def __init__(self, name: str = "dag"):
        self.name = name
        self.tasks: dict[str, Task] = {}

    def add_task(self, task: Task) -> Task:
        if task.name in self.tasks:
            raise DAGValidationError(f"duplicate task name: {task.name!r}")
        self.tasks[task.name] = task
        return task

    def task(self, name: str, *, depends_on: Iterable[str] = (), retries: int = 0,
              backoff_base: float = 1.0, timeout: float | None = None):
        """Decorator form: ``@dag.task(depends_on=["a", "b"])``."""
        def wrap(func):
            self.add_task(Task(
                name=name, func=func, depends_on=list(depends_on),
                retries=retries, backoff_base=backoff_base, timeout=timeout,
            ))
            return func
        return wrap

    def validate(self) -> None:
        """Raise DAGValidationError on missing deps or cycles."""
        for t in self.tasks.values():
            for dep in t.depends_on:
                if dep not in self.tasks:
                    raise DAGValidationError(
                        f"task {t.name!r} depends on unknown task {dep!r}"
                    )
        self._topological_layers()  # raises on cycle as a side effect

    def downstream_of(self, name: str) -> set[str]:
        """All tasks (direct + transitive) that depend on `name`."""
        children: dict[str, list[str]] = {n: [] for n in self.tasks}
        for t in self.tasks.values():
            for dep in t.depends_on:
                children.setdefault(dep, []).append(t.name)

        seen: set[str] = set()
        stack = list(children.get(name, []))
        while stack:
            n = stack.pop()
            if n in seen:
                continue
            seen.add(n)
            stack.extend(children.get(n, []))
        return seen

    def _topological_layers(self) -> list[list[str]]:
        """Kahn's algorithm, grouped into layers of mutually-independent
        tasks. Each layer can run fully in parallel once the previous
        layer has completed. Raises DAGValidationError on a cycle.
        """
        in_degree = {name: len(t.depends_on) for name, t in self.tasks.items()}
        remaining = set(self.tasks)
        layers: list[list[str]] = []

        while remaining:
            ready = sorted(n for n in remaining if in_degree[n] == 0)
            if not ready:
                cyclic = ", ".join(sorted(remaining))
                raise DAGValidationError(f"cycle detected among tasks: {cyclic}")
            layers.append(ready)
            for n in ready:
                remaining.discard(n)
            # a task's in-degree is just "how many of its deps are still
            # in `remaining`" (i.e. not yet completed in an earlier layer)
            for name in remaining:
                t = self.tasks[name]
                in_degree[name] = sum(1 for d in t.depends_on if d in remaining)
        return layers

    def execution_layers(self) -> list[list[str]]:
        """Public accessor: topologically-sorted layers of task names,
        where every task in a layer is independent of every other task
        in that same layer (safe to run in parallel)."""
        return self._topological_layers()

    def reset(self) -> None:
        """Reset all task runtime state back to PENDING (for re-runs)."""
        from .task import TaskStatus
        for t in self.tasks.values():
            t.status = TaskStatus.PENDING
            t.attempts = 0
            t.error = None
            t.result = None
            t.started_at = None
            t.finished_at = None

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "tasks": {n: t.to_dict() for n, t in self.tasks.items()},
            "layers": self._safe_layers(),
        }

    def _safe_layers(self):
        try:
            return self._topological_layers()
        except DAGValidationError:
            return None
