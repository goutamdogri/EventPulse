# Chaos predictions (PRD section 8: "the three failures you expect to hurt most")

Fill this in **before running any experiment** and commit it. A prediction written after the run is not a prediction.
`make chaos-report` puts each row next to the measured result in `docs/chaos-report.md` (only rows whose Experiment
is an id from `chaos/experiments/` and whose prediction is filled in).

For each one: which experiment, what you expect to break and how badly, how long until an alert fires (MTTD) and
until the steady state is back (MTTR). Say *why* in the notes below the table: the reasoning is what the comparison
tests.

| # | Experiment | What I expect to hurt most | Predicted MTTD | Predicted MTTR |
| --- | --- | --- | --- | --- |
| 1 |  |  |  |  |
| 2 |  |  |  |  |
| 3 |  |  |  |  |

## Why

1.
2.
3.

Written on: ____ (before the first `make chaos`)
