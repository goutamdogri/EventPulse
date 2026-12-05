# schemas

Avro schemas of the messages EventPulse puts on Kafka (Stage 3, S3-F7), and the policy that governs them.

| Path | What |
| --- | --- |
| `subjects.json` | registry subject -> ordered schema history + compatibility level |
| `events/v1.avsc`, `events/v2.avsc` | `events.raw-value` (v2 adds the optional `source`) |
| `config/v1.avsc` | `config.changed-value` (S3-F4): tenant config change events from the outbox, full config snapshot as `config_json` |
| `config/v2.avsc` | `config.changed-value` (Stage 5, S5-F6): adds `kind`, `entity_id`, `entity_version`, `deleted`, `entity_json`, `limits_json`, `endpoint_ids` (all with defaults); `version` is now `tenants.config_version` (every kind of admin write). Stage 6 (step 5b) adds the kinds `shard_map` and `ring` from the shard directory: `tenant_id` and key `__directory__`, `version` = the map epoch, empty snapshot; `kind` is a string with a default, so no v3 |
| `fixtures/incompatible/`, `fixtures/compatible/` | `events.raw-value` changes the policy must reject (rename without alias, type change, required field without default, removed field without default) / accept (optional field with a default) |
| `fixtures/config/` | the same for `config.changed-value` (`version` long to int, removing `config_json` / adding an optional `changed_by`) |

Each subject in `subjects.json` names its own `fixtures` directory: a fixture is written against ITS subject's schema.

- **Never edit a published version.** Add `vN+1.avsc` and append it to `files` in `subjects.json`.
- Check locally: `make schema-check` (needs the running registry; uses throw-away subjects, removes them after).
- Register for a deploy: `make schemas` (idempotent).
- Procedure: `docs/runbooks/schema-change.md`.

`rules/rule.schema.json` (S5-F7) is a JSON Schema of the alert rule body (admin API), not an Avro subject: it is not registered. `parseRule` (`packages/rules`) is authoritative; `packages/rules/src/schema.spec.ts` keeps the two in step.
