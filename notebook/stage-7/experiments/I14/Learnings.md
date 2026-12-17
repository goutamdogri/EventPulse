# I14 Learnings: alerting on causes vs symptoms

Every alert asks a person to stop and look. If most alerts turn out to be nothing, people learn to ignore them, and then they also ignore the one that matters. So what to alert on matters as much as whether alerting works.

There are two styles:

- **Cause-based:** "CPU is high", "the queue is long", "a pod restarted". Easy to write, and each sounds sensible.
- **Symptom-based:** "users are getting errors or slow answers faster than we can afford". EventPulse pages only on symptoms, through SLO burn-rate alerts (docs/alerts.md).

I14 loads a set of sensible-looking cause alerts next to the burn-rate ones, puts the system through a few things that do and don't hurt users, and checks which style fired when.

See also: [docs/alerts.md](../../../../docs/alerts.md) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**Cause alerts.** A threshold on something internal that might lead to user pain. The problem is the "might":
- High CPU can be a healthy pod doing its job.
- Lag can be a planned backfill.
- A restart can be a deploy.

And a cause list is never complete. A slow network, a bad config or a dependency's problem hurts users without crossing any of the thresholds.

**Symptom alerts and SLOs.** An SLO says what "good" means for users, e.g. 99 % of ingest requests faster than 50 ms. The error budget is the 1 % that may be bad. Alerting on the symptom means alerting when users actually get bad answers, whatever the cause.

**Burn rate.** How fast the budget is being used, as a multiple of "just right" (rate 1 uses exactly the whole budget in 30 days).
- **Fast burn page:** above 14.4x over both the last hour and the last 5 min. At that pace, 2 % of a month's budget is gone in an hour.
- **Slow burn page:** 6x over 6 h and 30 min.
- **Ticket:** 1x over 3 d and 6 h.

**Why two windows.** The long window (1 h) makes sure the problem is big enough to matter. The short one (5 min) makes sure it's still happening, so the page clears soon after a fix.

The cost is speed. With 100 % of requests bad, the 1 h window reaches 14.4 % only after 0.144 x 60 ≈ 8.6 min. A short, sharp incident (a 5 min stall) can end before it ever pages. That's by design: the budget says it can be afforded.

**`for:`.** A condition must stay true this long before the alert fires (pending until then). The cause rules use 1-2 min so a blip doesn't fire them; the burn-rate alerts use 1 min.

**Actionable.** The test for a page: is there something a person must do now, because users are hurt and it won't fix itself? An alert that fires with no user harm is noise. User harm with no alert is a miss.

**Windows remember.** The 1 h, 6 h and 3 d windows include what happened before. An alert can fire, or stay firing, in a run because of an earlier one. Results have to separate alerts carried over from alerts the run caused.

## Signals and what they mean

- **Cause alerts firing, by name.** What the cause style would have told someone.
- **Burn-rate alerts firing, by SLO.** What the symptom style told someone (pages and tickets).
- **The 1 min bad ratios** (errors, latency > 50 ms, freshness > 5 s). The ground truth: were users hurt right then?
- **Burn windows vs 0.144.** Why a page fired, or not yet: both the 5 min and 1 h lines must be above.
- **Pending alerts.** A condition that's true but hasn't lasted its `for:`.
- **The causes themselves** (pod CPU, lag, memory vs limit). Whether a cause alert's threshold was crossed for a reason that mattered.

## Pitfalls

- **One run is minutes, not a week.** The PRD's real version is a week of normal life plus chaos. Rare noise (a nightly job, a GC storm) won't show in 20 min.
- **The thresholds are guesses on purpose.** 0.8 CPU and 10 000 lag are the kind of numbers people pick. Others would fire more or less.
- **"Users hurt" depends on the SLOs.** Here that's ingest errors, latency and freshness. A harm outside them, such as a slow query API, wouldn't count.
- **Carried-over alerts.** A ticket from an earlier run's 6 h / 3 d window can be firing at the start. It's counted apart.
- **The page from slow-ingest is real.** It reaches webhook-sim's `/alerts/page` like any page.
