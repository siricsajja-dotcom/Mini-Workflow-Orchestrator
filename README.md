# Mini Workflow Orchestrator - August 2026

A small Airflow-style engine: define tasks as a DAG, run independent
branches in parallel, retry failed tasks with exponential backoff,
enforce per-task timeouts, and propagate failure downstream — with a
live web UI that shows the DAG as a graph, updating node status
(pending/running/success/failed/skipped/timed_out) as it runs.

Zero external dependencies — everything, including the web server, is
Python standard library (`concurrent.futures`, `threading`,
`http.server`). Clone it and run it; nothing to `pip install`.

## Features

- **DAG definition** — build a DAG by adding `Task`s with `depends_on`,
  or use the `@dag.task(depends_on=[...])` decorator form.
- **Topological scheduling** — Kahn's algorithm groups tasks into layers
  of mutually-independent work; each layer's tasks are submitted to a
  thread pool together and run concurrently.
- **Cycle / missing-dependency detection** — `dag.validate()` raises
  `DAGValidationError` with the offending task names before anything runs.
- **Retries with exponential backoff** — `Task(retries=3, backoff_base=0.5)`
  retries up to 3 additional times, waiting `0.5 * 2**(attempt-1)`
  seconds between attempts.
- **Per-task timeouts** — `Task(timeout=5.0)` stops *waiting* on a task
  after 5s and marks it `TIMED_OUT`, so the rest of the DAG isn't
  blocked by one hung task. (Python can't force-kill a thread; see the
  docstring on `Task` for what this does and doesn't guarantee.)
- **Failure propagation** — if a task's dependency `FAILED` or was
  `SKIPPED` or `TIMED_OUT`, the task itself is marked `SKIPPED` and
  never invoked. This cascades transitively down the DAG.
- **Live web UI** — `orchestrator.web.serve_dag(dag)` starts an HTTP
  server and runs the DAG on a background thread; the page at `/`
  polls `/api/state` every 500ms and redraws the DAG as an SVG graph,
  colored by status, click a node for attempt count / duration / error.

## Quick start

```bash
git clone <this repo> && cd dag-orchestrator

# Run the example pipeline headlessly, print final status:
python3 examples/sample_pipeline.py

# Run it with the live graph UI:
python3 examples/sample_pipeline.py --serve
# then open http://127.0.0.1:8765
```

### Minimal usage

```python
from orchestrator import DAG, Task, DAGExecutor

dag = DAG("my_pipeline")
dag.add_task(Task("extract", extract_fn))
dag.add_task(Task("transform", transform_fn, depends_on=["extract"],
                   retries=3, backoff_base=0.5))
dag.add_task(Task("load", load_fn, depends_on=["transform"], timeout=30.0))

result = DAGExecutor(dag, max_workers=4).run()
print(result.summary())        # {'success': 3}
print(result.success)          # True
```

Or with the decorator form:

```python
dag = DAG("my_pipeline")

@dag.task("extract")
def extract():
    ...

@dag.task("transform", depends_on=["extract"], retries=3)
def transform():
    ...
```

### With the live UI

```python
from orchestrator.web import serve_dag
serve_dag(dag, port=8765, max_workers=4)   # blocks; Ctrl-C to stop
```

## Layout

```
orchestrator/
  task.py       Task, TaskStatus
  dag.py         DAG: task registry, cycle detection, topological layers
  executor.py     DAGExecutor: parallel scheduling, retries, timeouts,
                  failure propagation
  web.py          stdlib-only HTTP server + background execution thread
static/
  index.html, style.css, app.js   the live SVG graph, polls /api/state
examples/
  sample_pipeline.py   parallel branches + a flaky task + a slow task
tests/
  test_orchestrator.py   11 tests covering validation and executor behavior
```

## Running tests

```bash
python3 -m unittest discover -s tests -v
```

## Design notes

- **Parallelism is a thread pool, not multiprocessing.** Tasks are
  expected to be I/O-bound (network calls, subprocess calls, DB
  queries) as in a typical data pipeline; CPU-bound tasks would want a
  process pool instead, which is a straightforward swap in
  `DAGExecutor` if you need it.
- **Timeouts are cooperative, not preemptive.** `_run_with_timeout`
  gives up *waiting* on a hung task's thread but cannot kill it — this
  is a fundamental Python limitation, not an oversight, and it's called
  out directly in the `Task` docstring. Real cancellation needs a
  cooperative flag the task checks periodically, or running the task
  as a subprocess you can actually terminate.
- **`DAGExecutor.run()` calls `dag.reset()` first**, so re-running the
  same `DAG` object (e.g. from a scheduler loop) starts clean rather
  than accumulating stale status from the previous run.
