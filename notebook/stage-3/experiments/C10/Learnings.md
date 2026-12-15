# C10 Learnings: writer and reader schemas, compatibility levels, and who checks what

An Avro record on Kafka carries no field names. It is the values one after the other, in the order of the **writer schema**, plus a 5-byte header with the writer schema's registry id. To read it, a consumer needs two schemas: the writer schema (fetched from the registry by that id) and its own **reader schema** (the one compiled into the consumer). Avro's schema resolution matches the two field by field and decides, before reading a byte, whether the reader can read that writer at all. A schema registry adds a gate in front of this: when a new version is registered under a subject, the registry checks it against the earlier versions under the subject's **compatibility level** and refuses it if the level says it could break a reader. The path of one schema change in EventPulse:

1. **Write the change** as a new file `schemas/events/vN+1.avsc` and append it to `subjects.json` (a published version is never edited).
2. **CI check.** `tools/schema-check` registers the whole history plus the candidate into a throw-away subject on a registry, under the subject's level. The registry, not the tool, decides. Red = incompatible.
3. **Register** at deploy (`make schemas`): the same check again on the real subject; an incompatible version gets HTTP 409 and no id.
4. **Producer** (ingest-api) looks up the id of its compiled-in writer schema at startup (it never registers) and writes `[0][id][Avro body]`.
5. **Consumer** (consumer-sink) sees an id it does not know, fetches that schema once, builds a **resolver** from its reader schema and that writer schema, and caches it per id.
6. **Decode.** Each record is read through the resolver: fields the reader does not know are skipped, fields the writer did not have are filled from the reader's default, promotions (int to long) are applied.
7. **Failure.** If the resolver cannot be built (or a record does not decode), the sink classes the record `PERMANENT_SCHEMA` and dead-letters it: a schema problem never fixes itself by retrying.

See also: `notebook/stage-3/learning/schema-management/1. why-schema-management-and-the-wire-format.md`, `2. schema-registry-subjects-versions-and-ids.md`, `3. compatibility-modes-and-safe-schema-changes.md` (the change matrix, section 10, and the C10 predictions table, section 20), `4. enforcing-schema-compatibility-in-ci-policy.md`, `docs/adr/0005-avro-vs-protobuf.md`, `docs/runbooks/schema-change.md`, `schemas/README.md`. Hypothesis and predictions: [Explanation.md](Explanation.md).

## Concepts

**Writer schema and reader schema.** The writer schema is the one the bytes were written with; the reader schema is the one the code wants. They are the same only when producer and consumer were built from the same version. Every compatibility question is "can THIS reader read data from THAT writer?". Example: a v1 consumer reading v2 data has reader v1, writer v2.

**Schema resolution rules (Avro).** For each reader field: if the writer has a field with the same name (or a name in the reader field's `aliases`), its value is read and converted if needed; if not, the reader's default is used; if there is no default, resolution fails. Writer fields the reader does not have are skipped. Types must match or be a **promotion**: int to long, float or double; long to float or double; float to double; string and bytes to each other. There is no demotion (long to int). An enum value the reader does not list fails unless the reader enum has a `default` symbol. A union value is read as the first reader branch that can read the writer's branch; a non-union reader can read a union writer only if every writer branch fits.

**Compatibility levels.** What the registry checks when a new version N is registered:
- `BACKWARD`: the new schema can READ data written with the previous version (new reader, old writer). Upgrade consumers first.
- `FORWARD`: the previous schema can read data written with the new one (old reader, new writer). Upgrade producers first.
- `FULL`: both, against the previous version.
- `*_TRANSITIVE`: the same, against EVERY earlier version, not only the last one.
- `NONE`: no check.
The registry's default is `BACKWARD`; EventPulse uses `FULL_TRANSITIVE` for `events.raw-value`, because producers and consumers deploy independently and a replay or a new consumer group reads old data from the start of the log.

**Why transitive matters (the default-removal trap).** v1 `{id}`, v2 adds `name` with default "", v3 removes that default. v2 reads v1 (default fills it), v3 reads v2 (v2 data always has `name`), so a non-transitive check accepts every step. But v3 cannot read v1 data: no value and no default. Only a transitive check compares v3 with v1. The cost of transitive: every version must be compatible with the whole history, so a mistake that got in (for example through `NONE`) blocks every later version that cannot be compatible with it too.

**Aliases.** A reader field can list old names: `{"name": "event_type", "aliases": ["type"]}` reads a writer field called `type`. Aliases are reader-side only. They help a NEW reader on OLD data. An OLD reader (no `event_type` in its schema, needs `type`) reading NEW data still finds no `type` and fails. So a rename with an alias is at best BACKWARD, never FORWARD.

**Rename = remove + add.** Avro has no rename. Renaming a required field removes a field without a default and adds one without a default: both directions fail. Renaming an OPTIONAL field (both with a default) is compatible in both directions, and that is the trap: each side silently gets the default (null) instead of the value. The check passes; the data is lost without an error.

**The resolver is built per writer version, not per record.** In avsc (the Avro library of the Node services), `reader.createResolver(writer)` compares the two schemas once and throws if ANY field, enum symbol or union branch of the writer cannot be read. So an enum symbol the reader does not know makes the whole writer version unreadable, even records that hold a known symbol. In the Java library the same case fails only at the record that holds the unknown symbol. The registry's checker is Java, the consumer is Node: the "how" of a failure differs, the "whether" should not.

**Logical types.** `timestamp-millis` is a `long` with a label. Resolution and the registry's check look at the underlying type, so `long` (timestamp-millis) to `int` is a long-to-int demotion.

**Bypass.** Setting a subject to `NONE`, registering, and setting the level back. The incompatible version gets an id and producers can write it. The check comes back, but it now compares every new version with that version too.

**Readers are not registered.** The registry only checks what is registered, and in EventPulse only producers' writer schemas are (`make schemas`). A consumer's reader schema is a file in the consumer's build. If a consumer ships a reader that does not fit the writers in the topic, nothing in the registry notices; the first record fails at the consumer. This is why the project's decisions table asks for schema tests in both directions (v-prev bytes with the v-new reader, and the opposite).

## Signals and what they mean

**Registry verdict** (`is_compatible` with `messages`, from `POST /compatibility/subjects/{s}/versions/latest?verbose=true`). A yes/no per candidate plus one message per broken rule (which field, which direction). It does not change anything: it is a dry run.

**Registration answer** (`POST /subjects/{s}/versions`). 200 with the id = registered (an identical schema returns its existing id, so registering is idempotent). 409 = incompatible with the level; 422 = not a valid schema. This is what a deploy step or a producer that registers on its own would see.

**CI tool exit code.** `tools/schema-check`: 0 = every version and the candidate accepted, 1 = something incompatible, 2 = registry unreachable (an infrastructure failure, not a verdict). A CI job that treats 2 like 1 would block merges when the registry is down.

**Decode outcome per cell.** Records ok / failed, and where it failed: at the resolver (the whole writer version is unreadable) or per record. Plus the fields a reader silently drops (writer fields with no matching reader field) and the fields it fills from defaults. Dropped and defaulted are normal for added or removed optional fields; on a rename they are the data loss.

**`ep_schema_deserialize_failures_total{reason}`** (counter, per sink). Records that could not be decoded: `incompatible_schema` (the resolver could not be built), `unknown_schema_id` (the id is not in the registry), `avro_decode` (the bytes do not decode), `not_avro`, `json_not_accepted`. Cumulative: take the increase over a window.

**`ep_schema_records_decoded_total{writer_id}`** (counter, per sink; added by C10). Records decoded, by the writer schema id they carried. Shows which writer versions a reader really met. Two ids at once = two producer versions in the topic.

**`ep_schema_ids_in_use`** (gauge). Distinct writer ids decoded in the last 10 minutes. **`ep_schema_reader_info{reader}`** (gauge, value 1; added by C10): which reader schema file the sink was started with.

**`ep_dlq_published_total{error_class}`** (counter). Dead letters; a schema failure is `PERMANENT_SCHEMA`. Each one needs a replay after the reader is fixed. **`dlq_meta.error_message`** holds the consumer's exception text for each dead letter.

**`ep_schema_registry_requests_total{op,result}`** (counter, API and sinks). A healthy pipeline calls the registry only at startup (the API's lookup) and once per new writer id (a sink's `get_by_id`); everything after is cached. A steady rate would mean the cache is not working.

## Pitfalls

- **BACKWARD sounds safe for old consumers, but it protects only NEW readers on OLD data.** Old consumers on new data is FORWARD.
- **A passing check is not "safe".** It means decoding will not throw. A renamed optional field and a changed default pass every level and still change what the data means.
- **The check sees only registered schemas.** A consumer's reader schema is never registered in EventPulse, so a broken reader is found by the first record, not by CI, unless the reader is tested too.
- **Same text, same id.** The registry gives identical schema text the same global id in every subject. A throw-away subject holding a schema that the real subject also holds shares its id; hard-deleting the throw-away subject must not remove an id that real data uses.
- **Hard delete breaks readers.** Records already in the log carry the id; deleting the version leaves them undecodable (`unknown_schema_id`). Throw-away subjects are fine to delete only because their data is thrown away too.
- **The global default level.** A subject without its own config inherits the registry's global level (`BACKWARD` unless changed). Each test subject must have its level set explicitly, or the experiment silently tests BACKWARD.
- **Library differences.** The registry (Java) and the Node consumer (avsc) implement the same rules separately. Aliases, logical types, enum defaults and unions are where they are most likely to differ. A verdict from the registry is a prediction about the consumer, not a measurement of it.
- **Two sinks on one topic write the same keys.** In the live part both sinks insert into the same table; the second insert of a key is a duplicate, not an error. Per sink, inserted + duplicates is what to compare with the events accepted, not inserted alone.
