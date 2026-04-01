# dags/order_report_solution.py
#
# Airflow 3.1 Exercise — Single Responsibility Tasks & Branching (SOLUTION)
#
# Scenario
# --------
# Every morning this DAG checks daily order revenue against a target.
# If the target is met it logs a success summary. If not, it raises an alert.
# Either way, the result is printed as a JSON record.
#
# The problem: all of this lives in one @task. When it runs, the Graph view
# shows a single node — green means everything worked, red means something
# failed, but there is no way to tell what or why. The if/else routing is
# also invisible; you cannot see which path was taken.
#
# Your task
# ---------
# Refactor `process_orders` into focused single-responsibility tasks.
# Use @task.branch to make the routing explicit in the DAG graph so that
# the path taken on each run is visible in the Airflow UI.
#
# Read README.md before editing this file.

from __future__ import annotations

from datetime import datetime
from collections import defaultdict

from airflow.sdk import DAG, task
from airflow.utils.trigger_rule import TriggerRule


DAILY_TARGET = 500.00


# ---------------------------------------------------------------------------
# Do not modify — simulates a database fetch.
# ---------------------------------------------------------------------------
def _query_orders(date_str: str) -> list[dict]:
    return [
        {"order_id": "O001", "product_id": "P001", "qty": 10, "price": 9.99},
        {"order_id": "O002", "product_id": "P002", "qty":  3, "price": 49.99},
        {"order_id": "O003", "product_id": "P001", "qty":  5, "price": 9.99},
        {"order_id": "O004", "product_id": "P003", "qty":  2, "price": 19.99},
        {"order_id": "O005", "product_id": "P002", "qty":  1, "price": 49.99},
    ]


with DAG(
    dag_id="order_report_solution",
    tags=["exercise", "srp"],
):

    # -----------------------------------------------------------------------
    # BLOATED TASK — do not modify. Read it carefully before writing your
    # refactored tasks below.
    # -----------------------------------------------------------------------
    @task
    def process_orders(ds):

        # Responsibility 1: fetch orders
        orders  = _query_orders(ds)

        # Responsibility 2: compute revenue
        revenue = round(sum(order["qty"] * order["price"] for order in orders), 2)
        print(f"Revenue for {ds}: ${revenue:.2f}")

        # Responsibility 3: branch — decide outcome based on target
        if revenue >= DAILY_TARGET:
            print(f"Target met: ${revenue:.2f} >= ${DAILY_TARGET:.2f}")
            status = "success"
        else:
            print(f"ALERT — target missed: ${revenue:.2f} < ${DAILY_TARGET:.2f}")
            status = "underperformance"

        # Responsibility 4: print the result as a JSON record
        print({"date": ds, "revenue": revenue, "status": status})

    process_orders()

    # =======================================================================
    # YOUR REFACTORED DAG
    # =======================================================================

    # -----------------------------------------------------------------------
    # RESPONSIBILITY 1 — fetch_orders
    #
    # Query orders. This function should include `ds` as a parameter
    # Pass `ds` to the `_query_orders` function and return the result
    # -----------------------------------------------------------------------

    @task
    def fetch_orders(ds) -> list[dict]:
        orders = _query_orders(ds)
        print(f"Fetched {len(orders)} orders for {ds}")
        return orders

    # -----------------------------------------------------------------------
    # RESPONSIBILITY 2 — compute_revenue
    #
    # Receive the order list from fetch_orders and return the total revenue
    # as a float, rounded to two decimal places.
    # -----------------------------------------------------------------------

    @task
    def compute_revenue(orders: list[dict]) -> float:
        revenue = round(sum(o["qty"] * o["price"] for o in orders), 2)
        print(f"Total revenue: ${revenue:.2f}")
        return revenue

    # -----------------------------------------------------------------------
    # RESPONSIBILITY 3 — check_target  (@task.branch)
    #
    # Receive the revenue float from compute_revenue.
    # Return the task_id of the next task to run:
    #   - "target_met"        if revenue >= DAILY_TARGET
    #   - "target_missed"     otherwise
    #
    # Use the @task.branch decorator. Airflow will skip the task whose
    # task_id was not returned, making the chosen path visible in the graph.
    # -----------------------------------------------------------------------

    @task.branch
    def check_target(revenue: float) -> str:
        if revenue >= DAILY_TARGET:
            return "target_met"
        return "target_missed"

    # -----------------------------------------------------------------------
    # RESPONSIBILITY 3a — target_met
    #
    # Receive the revenue float and log that the daily target was achieved.
    # This task runs only when check_target returns "target_met".
    # -----------------------------------------------------------------------

    @task
    def target_met(revenue: float) -> None:
        print(f"Target met: ${revenue} >= ${DAILY_TARGET}.")

    # -----------------------------------------------------------------------
    # RESPONSIBILITY 3b — target_missed
    #
    # Receive the revenue float and log an alert that the target was missed.
    # This task runs only when check_target returns "target_missed".
    # -----------------------------------------------------------------------

    @task
    def target_missed(revenue: float) -> None:
        print(f"Target missed: ${revenue} < ${DAILY_TARGET}.")

    # -----------------------------------------------------------------------
    # RESPONSIBILITY 4 — write_json
    #
    # Receive the revenue float and the logical date string (ds).
    # Derive revenue status ("success" or "underperformance") and print the record:
    #   {"date": ds, "revenue": revenue, "status": status}
    #
    # This task must run regardless of which branch was taken, so set:
    #   trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    # -----------------------------------------------------------------------

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def write_json(revenue: float, ds: str,) -> None:
        status = "success" if revenue >= DAILY_TARGET else "underperformance"
        record = {"date": ds, "revenue": revenue, "status": status}
        print(record)

    # -----------------------------------------------------------------------
    # WIRING
    #
    # Chain your tasks so the DAG graph looks like this:
    #
    #   fetch_orders –– compute_revenue –– check_target –– target_met \
    #                                                 \                write_json
    #                                                   target_missed /
    #
    # The graph will show exactly which branch ran on each DAG run —
    # something the bloated single task makes completely invisible.
    # -----------------------------------------------------------------------

    orders  = fetch_orders()
    revenue = compute_revenue(orders)
    branch  = check_target(revenue)
    met     = target_met(revenue)
    missed  = target_missed(revenue)
    report  = write_json(revenue)

    branch >> [met, missed] >> report