"""Example DAG: a small "ETL-ish" pipeline with parallel branches, a task
that fails a couple of times before succeeding (to show retry/backoff),
and a task that fails permanently (to show failure propagation skipping
its downstream task).

Run it headless:
    python3 -m examples.sample_pipeline

Run it with the live web UI:
    python3 -m examples.sample_pipeline --serve
"""
from __future__ import annotations

import random
import sys
import time

sys.path.insert(0, ".")
from orchestrator import DAG, Task, DAGExecutor  # noqa: E402


def build_dag() -> DAG:
    dag = DAG("sample_etl_pipeline")

    def extract_orders():
        time.sleep(0.6)
        return {"rows": 1200}

    def extract_customers():
        time.sleep(0.4)
        return {"rows": 300}

    flaky_state = {"n": 0}

    def transform_join():
        # Fails the first two attempts to demonstrate retry + backoff,
        # then succeeds on the third.
        flaky_state["n"] += 1
        time.sleep(0.3)
        if flaky_state["n"] < 3:
            raise RuntimeError(f"transient join failure (attempt {flaky_state['n']})")
        return {"rows": 1200}

    def enrich_geo():
        time.sleep(0.5)
        return {"enriched": True}

    def compute_aggregates():
        time.sleep(0.4)
        return {"aggregates": 42}

    def load_warehouse():
        time.sleep(0.3)
        return {"loaded": True}

    def send_slow_webhook():
        # Deliberately slower than its timeout to show a TIMED_OUT task.
        time.sleep(3.0)
        return {"sent": True}

    def refresh_downstream_dashboard():
        # Depends on the webhook above; should be SKIPPED because the
        # webhook task times out and never succeeds.
        time.sleep(0.1)
        return {"refreshed": True}

    dag.add_task(Task("extract_orders", extract_orders))
    dag.add_task(Task("extract_customers", extract_customers))
    dag.add_task(Task(
        "transform_join", transform_join,
        depends_on=["extract_orders", "extract_customers"],
        retries=3, backoff_base=0.2,
    ))
    dag.add_task(Task("enrich_geo", enrich_geo, depends_on=["transform_join"]))
    dag.add_task(Task("compute_aggregates", compute_aggregates, depends_on=["transform_join"]))
    dag.add_task(Task(
        "load_warehouse", load_warehouse,
        depends_on=["enrich_geo", "compute_aggregates"],
    ))
    dag.add_task(Task(
        "send_slow_webhook", send_slow_webhook,
        depends_on=["load_warehouse"], timeout=1.0, retries=0,
    ))
    dag.add_task(Task(
        "refresh_downstream_dashboard", refresh_downstream_dashboard,
        depends_on=["send_slow_webhook"],
    ))
    return dag


def main():
    dag = build_dag()
    if "--serve" in sys.argv:
        from orchestrator.web import serve_dag
        serve_dag(dag, port=8765, max_workers=4)
    else:
        result = DAGExecutor(dag, max_workers=4).run()
        print("\nFinal status:")
        for name, t in dag.tasks.items():
            print(f"  {name:32s} {t.status.value:10s} attempts={t.attempts} "
                  f"duration={t.duration() and round(t.duration(), 2)}")
        print("\nSummary:", result.summary())
        print("Overall success:", result.success)


if __name__ == "__main__":
    main()
