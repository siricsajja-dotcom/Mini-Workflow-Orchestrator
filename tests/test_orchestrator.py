import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from orchestrator import DAG, Task, DAGExecutor, DAGValidationError, TaskStatus


class TestDAGValidation(unittest.TestCase):
    def test_cycle_detected(self):
        dag = DAG()
        dag.add_task(Task("a", lambda: None, depends_on=["c"]))
        dag.add_task(Task("b", lambda: None, depends_on=["a"]))
        dag.add_task(Task("c", lambda: None, depends_on=["b"]))
        with self.assertRaises(DAGValidationError):
            dag.validate()

    def test_missing_dependency(self):
        dag = DAG()
        dag.add_task(Task("a", lambda: None, depends_on=["ghost"]))
        with self.assertRaises(DAGValidationError):
            dag.validate()

    def test_duplicate_task_name(self):
        dag = DAG()
        dag.add_task(Task("a", lambda: None))
        with self.assertRaises(DAGValidationError):
            dag.add_task(Task("a", lambda: None))

    def test_layers_group_independent_tasks(self):
        dag = DAG()
        dag.add_task(Task("a", lambda: None))
        dag.add_task(Task("b", lambda: None))
        dag.add_task(Task("c", lambda: None, depends_on=["a", "b"]))
        layers = dag.execution_layers()
        self.assertEqual(len(layers), 2)
        self.assertEqual(set(layers[0]), {"a", "b"})
        self.assertEqual(layers[1], ["c"])


class TestExecutor(unittest.TestCase):
    def test_simple_success(self):
        dag = DAG()
        calls = []
        dag.add_task(Task("a", lambda: calls.append("a")))
        dag.add_task(Task("b", lambda: calls.append("b"), depends_on=["a"]))
        result = DAGExecutor(dag, max_workers=2).run()
        self.assertTrue(result.success)
        self.assertEqual(calls, ["a", "b"])

    def test_independent_branches_run_in_parallel(self):
        dag = DAG()
        dag.add_task(Task("a", lambda: time.sleep(0.3)))
        dag.add_task(Task("b", lambda: time.sleep(0.3)))
        t0 = time.monotonic()
        DAGExecutor(dag, max_workers=2).run()
        elapsed = time.monotonic() - t0
        # if these ran serially it'd take >= 0.6s; parallel should be ~0.3s
        self.assertLess(elapsed, 0.55)

    def test_failure_propagates_as_skip(self):
        dag = DAG()

        def boom():
            raise RuntimeError("nope")

        dag.add_task(Task("a", boom))
        dag.add_task(Task("b", lambda: "ok", depends_on=["a"]))
        result = DAGExecutor(dag, max_workers=2).run()
        self.assertFalse(result.success)
        self.assertEqual(dag.tasks["a"].status, TaskStatus.FAILED)
        self.assertEqual(dag.tasks["b"].status, TaskStatus.SKIPPED)

    def test_retries_then_succeeds(self):
        dag = DAG()
        state = {"n": 0}

        def flaky():
            state["n"] += 1
            if state["n"] < 3:
                raise RuntimeError("transient")
            return "ok"

        dag.add_task(Task("a", flaky, retries=5, backoff_base=0.01))
        result = DAGExecutor(dag, max_workers=1).run()
        self.assertTrue(result.success)
        self.assertEqual(dag.tasks["a"].attempts, 3)

    def test_retries_exhausted_fails(self):
        dag = DAG()

        def always_fails():
            raise RuntimeError("nope")

        dag.add_task(Task("a", always_fails, retries=2, backoff_base=0.01))
        result = DAGExecutor(dag, max_workers=1).run()
        self.assertFalse(result.success)
        self.assertEqual(dag.tasks["a"].status, TaskStatus.FAILED)
        self.assertEqual(dag.tasks["a"].attempts, 3)  # 1 initial + 2 retries

    def test_timeout_marks_timed_out_without_blocking(self):
        dag = DAG()
        dag.add_task(Task("a", lambda: time.sleep(2), timeout=0.2))
        t0 = time.monotonic()
        result = DAGExecutor(dag, max_workers=1).run()
        elapsed = time.monotonic() - t0
        self.assertFalse(result.success)
        self.assertEqual(dag.tasks["a"].status, TaskStatus.TIMED_OUT)
        self.assertLess(elapsed, 1.0)  # executor didn't wait for the full 2s

    def test_reset_allows_rerun(self):
        dag = DAG()
        state = {"n": 0}

        def f():
            state["n"] += 1
            return state["n"]

        dag.add_task(Task("a", f))
        DAGExecutor(dag, max_workers=1).run()
        self.assertEqual(dag.tasks["a"].status, TaskStatus.SUCCESS)
        DAGExecutor(dag, max_workers=1).run()  # run() calls reset() internally
        self.assertEqual(state["n"], 2)


if __name__ == "__main__":
    unittest.main()
