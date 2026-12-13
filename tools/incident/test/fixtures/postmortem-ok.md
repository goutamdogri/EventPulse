# Postmortem: 503s during an ingest-api rollout

Status: final

## Summary and impact
- 37 failed requests.

## Timeline
| Time (UTC) | Phase | Source | What | Detail |
| --- | --- | --- | --- | --- |
| 2025-12-14 10:02:05 | detection | rollout | x | y |

## Root cause and contributing factors
- preStop shorter than the DNS TTL.

## What went well
- The audit caught it.

## What went poorly
- No alert.

## Where we got lucky
- Low traffic.

## Action items

| # | Action | Owner | Due | Tracking | Verified by |
| --- | --- | --- | --- | --- | --- |
| 1 | preStop 8 -> 12 s | goutam | 2025-12-20 | https://github.com/o/r/issues/1 | commit abc1234 + 5 clean rollout-audit runs |
| 2 | alert on rollout errors | goutam | 2099-01-31 |  |  |
