# Estimating savings

Savings estimates are where a cost report earns or loses trust. One inflated number makes readers discount every other finding. Be specific, conservative and transparent.

## Rules

1. **Show your work.** Every estimate states the formula, its inputs (with the query each came from) and its assumptions.
2. **Monthly, in the user's currency.** Normalize from the lookback window: `monthly = value_in_window × 30 / days_in_window`. If a resource existed for only part of the window, normalize over the days it was active. Call out seasonality (month-end jobs, one-off backfills) instead of normalizing it away.
3. **Ranges, not false precision.** Give `low–high` when the result depends on how the workload behaves after the change. Give a single number only when the saving is mechanical (e.g. deleting storage, removing an idle cluster). Round to two significant figures ($1,900, not $1,873.42).
4. **The low end must be defensible.** It's what the team should expect if the fix behaves as cautiously modeled. The high end is a plausible upper bound, not a best-case fantasy.
5. **Confidence label** on every finding:
   - **High**: mechanical (idle time with a known schedule, deleted storage, a feature that's switched off).
   - **Medium**: depends on workload behavior after the change (resizing, incremental models, frequency changes).
   - **Low**: heuristic or advisory (re-platforming, query rewrites you haven't tested).
6. **No double counting.** When findings touch the same resource (e.g. auto-suspend *and* downsizing on one warehouse), estimate the second one on the baseline left after the first. The report total is the overlap-adjusted sum. Say which findings overlap.
7. **Never exceed spend.** The savings on a resource can't exceed what it costs in the window.
8. **Net of new costs.** Subtract what the fix adds: extra resumes, a bigger warehouse for one job, merge overhead, slower queries elsewhere. If the fix might *cost* money (upsizing), the low end may be ≤ 0. Say so.
9. **Price per unit.** Use the user's rate. If they don't know it, use the playbook's default and label every figure "at an assumed $X/unit".

## Common formulas

Platform playbooks supply the unit rates (credits/hour per size, $ per TB-month, etc.).

### Idle compute recovered
Compute billed while nothing ran.
```
savings = idle_units_recoverable × price
```
Prefer simulating the new setting against real query arrival times (the playbook has a query for this) over a flat percentage. When you lower an idle timeout, add back the cost of the extra restarts it causes (most platforms bill a minimum per start).

### Resizing
For a resize with rate ratio `r = new_rate / current_rate` (e.g. 0.5 for one size down):
```
high = (1 − r) × current_cost                                   # nothing slows down
low  = (1 − r) × (idle_cost + cost_of_work_that_won't_slow_down)  # scan-heavy work slows proportionally, so costs the same
```
Work that won't slow down: small queries dominated by fixed overhead, idle time, minimum-billing increments. Scan-heavy work tends to scale roughly linearly with size, so it saves little. Risk: higher latency, more queueing, possible spill. Recommend trying it for a week and checking.

### Upsizing for spill or memory pressure
```
new_cost = current_cost × (new_rate / current_rate) × (new_runtime / current_runtime)
```
This saves money only if runtime drops by more than the rate goes up. That's common with heavy remote spill, but you can't know without testing. Report it as a performance fix with `low = 0` unless you have evidence.

### Full rebuild → incremental processing
```
current = runs × cost_per_full_run
after   = runs × cost_per_full_run × min(1, changed_fraction × overhead) + periodic_full_rebuilds
savings = current − after
```
`changed_fraction` is new or changed rows per run ÷ total rows (from row counts, partition dates or source growth). `overhead` covers merge and lookup costs; use **3 for the low estimate and 1.5 for the high**. A merge/upsert into a large target can scan the whole target on every run unless it's pruned (e.g. with incremental predicates). Unless you've measured otherwise, give the **low** estimate a floor of 20% of a full run's cost per run. If you can't estimate `changed_fraction`, say so and give the formula with an example instead of a number.

### Lower frequency (schedules, BI refresh, polling)
```
savings = cost_per_run × (current_runs − proposed_runs)
```
The proposed frequency must match how often the source data actually changes. Cite the evidence.

### Repeated identical work (caching, materializing)
```
savings = cost_per_run × (runs − necessary_runs) − cost_of_materializing
```
`necessary_runs` is the number of times the underlying data actually changed.

### Storage removed or retention reduced
```
monthly_savings = bytes_removed / 1024⁴ × price_per_TB_month
```
Dropped or rewritten data often stays billable for a while (time travel, fail-safe, snapshots). Say when the savings start.

### Serverless or background feature removed
```
high = feature_cost
low  = feature_cost − estimated_extra_query_cost_without_it
```
If you can't estimate the extra query cost, set `low` to half the feature cost, mark the confidence Low, and recommend a trial (switch off, measure for 1–2 weeks).

### Spark: time is money on a running cluster
Spark event logs show executor time, not the bill. Price it per executor core-hour (the Spark playbook shows how to derive the rate):
```
cost_per_run      = allocated_core_h × price_per_core_h  (+ driver and platform fees, if known)
time_saved_per_run = low/high from the pattern (e.g. a share of the stage's time at stake)
monthly_savings   = time_saved_per_run (h) × cores held during that time × price_per_core_h × runs_per_month
```
On a fixed-size cluster, "cores held" is all allocated cores, even if only one task was running. With dynamic allocation, use the cores actually held (lower). Report the **time saved per run** next to the money: for a slow job, the runtime is often what the team cares about most. Idle-executor savings (no speedup) are `idle_core_h × fraction recoverable × price × runs`, with the fraction from the pattern.

## How to write it in the report

> **Estimated savings:** $1,100–$1,600/month · Medium confidence
> Formula: idle credits recovered (simulation) × $3.00/credit (*assumed rate*).
> Inputs: 512 idle credits in 30 days on `BI_WH` (query `04_idle_time` [A]); simulated idle at AUTO_SUSPEND=60 s: 140–155 credits including extra resumes ([B]).
> Assumptions: query arrival pattern stays the same; the BI tool's cache absorbs the lost warehouse cache.
