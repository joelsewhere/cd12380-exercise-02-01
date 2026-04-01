# Exercise: Single Responsibility

## Scenario

Every morning a DAG checks daily order revenue against a target. If the
target is met it logs a success; if not, it raises an alert. Either way,
the result is printed as a record.

All of this is crammed into one `process_orders` task — the Graph view
shows a single node with no visibility into which step failed or which
branch was taken.

---

## Your task

Refactor `process_orders` into five focused tasks and wire them together.
Use `@task.branch` to make the routing decision an explicit node in the graph.

```
fetch_orders –– compute_revenue –– check_target –– target_met  \
                                              \                 write_json
                                                target_missed /
```

---

## Tasks to implement

1. **`fetch_orders`** — fetch and return the raw order list.
2. **`compute_revenue`** — receive orders, return total revenue as a float.
3. **`check_target`** — `@task.branch` returning `"target_met"` or `"target_missed"`.
4. **`target_met` / `target_missed`** — receive revenue and log the outcome.
5. **`write_json`** — receive revenue and ds, print the result record. Must run after either branch using `TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS`.

Do not modify `process_orders` — use it as your reference.