# genesys-unitary-dispatcher

**Request Unitary** — the multi-tag dispatcher Lambda for Genesys Cloud. Each
invocation runs one or more **tags** (workflows) that [dispatcher.json](#dispatcherjson)
allows, writes one flat payload file **per organization per tag** to the logs
bucket, and returns a list of where each one went, for the Step Function.

**How it works** — step-by-step logic, diagrams, token handling and failure
behavior: [docs/how-it-works.md](docs/how-it-works.md).

This repo contains Request Unitary and the **contracts process** it can run as
an ids source: transcription files → parquet (core + EAV attributes, with
technical columns) → conversation ids per Genesys organization. **Unitary
Status** (polls a jobId until the job completes) and **Unitary Download**
(fetches the result into `landing`) read the payload this Lambda writes, and
live elsewhere.

```
EventBridge (event / scheduled) ──► Step Function ──► Request Unitary ──► logs bucket
                                                          │                   │
                                  token_manager ◄─────────┘      Unitary Status / Download
                                  (SSM + Secrets Manager + DynamoDB cache)
```

## Flows

A flow is defined by tagging endpoints in the endpoint files that `core.json`
references. An endpoint's `type` decides which stage it fills:

| type | stage | meaning |
|---|---|---|
| `unitary` | `request_context` | the direct call, or the initial listing |
| `init` | `request_init` | starts an async job, returns a `jobId` |
| `status` | `request_status` | polled until the job completes |
| `url` | `request_url` | a call whose ids come from `entry["ids"]` itself rather than a preceding stage (e.g. transcripts: `{conversationId}`/`{communicationId}` are already known from the conversations download) |

`funcionarios_programaciones` is the exception: its three endpoints are all
`"type": "unitary"` too, same as every other flow's direct calls, so `type`
can't tell them apart under one tag. They're keyed by their literal endpoint
*name* instead (`endpoints.STAGE_BY_NAME`, checked before the `type` table
above):

| endpoint name | stage | meaning |
|---|---|---|
| `funcionarios_schedules_id` | `request_context` | lists a business unit's week schedule ids |
| `funcionarios_schedules` | `request_status` | the full agent schedules for one of those (needs `{scheduleId}`, only known once `request_context` responds, so it's left as a placeholder same as `{communicationId}`) |
| `funcionarios_codigo_actividad` | `request_activity` | a business unit's activity code catalog |
| `transacciones_pronosticos_data` | `request_status` | one short-term forecast's data (needs `{forecastId}`, only known once `request_context`, the week's forecast list, responds) |

Current tags:

| tag | stages | endpoints |
|---|---|---|
| `surveys` | `request_context` | `conversations_surveys_result` (GET `/quality/surveys/{surveyId}`, one call per surveyId, any status, no polling) |
| `transcripts` | `request_context` → `request_url` | `conversations_participants` (GET `/conversations/{conversationId}`, the conversation itself, sent along with each transcript download), `transcripts_url` (GET `/speechandtextanalytics/conversations/{conversationId}/communications/{communicationId}/transcripturl`, one call per (conversationId, communicationId) pair — see [Payload](#payload)) |
| `transcript_events` | `request_url` | `transcript_events_url` (the same call as `transcripts_url`; only its ids source differs — real-time events instead of a daily download) |
| `recordings` | `request_context` → `request_url` | `transacciones_grabaciones` (GET `/conversations/{conversationId}/recordings?formatId=MP3&mediaFormats=MP3&locale=en-US`, lists the conversation's recordings; `result_data: "selfUri"` — the recording id is its last segment, also its `id`), `transacciones_grabaciones_url` (GET `/conversations/{conversationId}/recordings/{recordingId}?formatId=MP3&download=true&locale=en-US&mediaFormats=MP3`, the recording with its MP3 download URL in `mediaUris`; `{recordingId}` is only known once `request_context` responds, so it's left as a placeholder like `{scheduleId}`) |
| `funcionarios_adherencia` | `request_init` → `request_status` | `adherence_historical_init` (POST, one bulk job per management unit; no `userIds`, so it covers every user in the unit), `adherence_agent_status` |
| `transacciones_pronosticos` | `request_context` → `request_status` | `transacciones_pronosticos` (GET `/workforcemanagement/businessunits/{businessUnitId}/weeks/{weekDateId}/shorttermforecasts`, the week's short-term forecasts; `result_data: "selfUri"` → its last segment is `{forecastId}`, the same as `id`), `transacciones_pronosticos_data` (GET `.../shorttermforecasts/{forecastId}/data`, that forecast's data: `result.planningGroups[]` with `offeredPerInterval` and `averageHandleTimeSecondsPerInterval` per planning group, or a `downloadUrl` when the forecast is too big to come inline). One call per business unit; `{weekDateId}` (`yyyy-mm-dd`, the business unit's week start) and `{forecastId}` are filled by Download |
| `funcionarios_grupos_planificacion` | `request_context` | `funcionarios_grupos_planificacion` (GET `/workforcemanagement/businessunits/{businessUnitId}/planninggroups`, the business unit's planning groups). One call per business unit |
| `funcionarios_programaciones` | `request_context` → `request_status` → `request_activity` | `funcionarios_schedules_id` (GET, lists a business unit's week schedule ids), `funcionarios_schedules` (POST, the full agent schedules for one of those), `funcionarios_codigo_actividad` (GET, the business unit's activity code catalog — for identifying shift activities later) |

Adding a flow needs two things: tag its endpoints here (no code change, as
long as it's built from stage types already in the table above), and add it
to [dispatcher.json](#dispatcherjson) (enabled, its domain, its `id_kind`) —
otherwise the tag exists in the catalog but the run refuses it. A tagged
endpoint whose `type` maps to no stage (e.g. `result`) is rejected rather than
silently dropped.

## dispatcher.json

`<resources bucket>/params/genesys/api/dispatcher.json` is the master switch
for which tags may run and where their output goes — an S3 edit, not a
deploy:

```json
{
  "domains": {
    "transacciones": {"output_base_path_key": "base_path"},
    "funcionarios":  {"output_base_path_key": "base_path_wfm"}
  },
  "flows": {
    "surveys":                 {"enabled": true, "domain": "transacciones", "id_kind": "survey"},
    "transcripts":              {"enabled": true, "domain": "transacciones", "id_kind": "transcript_session"},
    "transcript_events":        {"enabled": true, "domain": "transacciones", "id_kind": "transcript_event"},
    "recordings":               {"enabled": true, "domain": "transacciones", "id_kind": "recording"},
    "funcionarios_adherencia": {"enabled": true, "domain": "funcionarios",  "id_kind": "management_unit"},
    "funcionarios_programaciones": {
      "enabled": true, "domain": "funcionarios", "id_kind": "management_unit_schedule"
    },
    "transacciones_pronosticos":          {"enabled": true, "domain": "transacciones", "id_kind": "business_unit"},
    "funcionarios_grupos_planificacion": {"enabled": true, "domain": "funcionarios", "id_kind": "business_unit"}
  }
}
```

- **`enabled`** — a kill switch. A disabled or undeclared tag fails the run
  before any ids are read, even if its endpoints are still tagged.
- **`domain`** → **`output_base_path_key`** — which `config.output` key (SSM)
  this tag's downloads are saved under; see [Payload](#payload).
- **`id_kind`** — `"tags": "all"` expands to every *enabled* flow whose
  `id_kind` is `"conversation"`, `"survey"` or `"transcript_session"`. All
  three come from the same conversations_details download, just a different
  part of the same records (see [Ids from the Genesys conversations
  download](#ids-from-the-genesys-conversations-download)); `"transcript_event"`,
  adherence's `"management_unit"` and `funcionarios_programaciones`'
  `"management_unit_schedule"` keep those three out of `"all"` since none is
  driven by a `date` the same way. With `ids_source: "conversations_details"`,
  ids are resolved once per distinct `id_kind` among the tags run — a
  `"survey"` tag and a `"transcript_session"` tag in the same run never share
  an ids list, even though both come from that day's files. An organization
  with ids for one kind but none for another (e.g. no surveys that
  day) simply gets no file for that tag — it's not a failure.

This is config, not code: turning a flow on/off, moving it to a different
domain, or adding a domain's output path is a `dispatcher.json` edit. Adding a
genuinely new stage type (a new row in the Flows table above) still needs a
code change in `endpoints.py`/`payload.py`; `dispatcher.json` only configures
flows built from stage types the code already understands. Endpoint
definitions (`unitary.json`/`status.json`) stay the only source of truth for
URLs/methods/bodies — `dispatcher.json` never duplicates them.

## Event

The event names the tag and the ids per organization, inline or in S3:

```json
{"tag": "surveys",
 "organizations": [{"organization_id": "org-3", "ids": ["06dc7cc5-..."]}]}
```

```json
{"tag": "funcionarios_adherencia",
 "ids_location": {"bucket": "landing", "key": "funcionarios/.../management_units.json"}}
```

An S3 **Object Created** event through EventBridge works too: the bucket and
key come from `detail`, the tag from `tag` or `detail.tag` (set it with the
rule's input transformer). The ids file holds the same organizations list,
either bare or as `{"organizations": [...]}`. Bucket names may be logical
(`landing`) or full (`augusta-nexa-dev-landing`).

Organizations repeated across entries are merged, ids are de-duplicated and
sorted, and organizations with no ids are dropped. An entry missing
`organization_id` or `ids` is an error, so a typo like `"id"` can't silently
drop an organization.

### Several flows in one run

```json
{"tags": ["surveys", "recordings"], "ids_source": "conversations_details", "date": "2026-08-13"}
{"tags": "all", "ids_source": "conversations_details", "date": "2026-08-13"}
```

`tags` runs several flows: ids are resolved once per distinct `id_kind`
among them (not once overall — see [dispatcher.json](#dispatcherjson)), each
organization's token is requested once for the whole run, and each
(tag, organization) pair gets its own payload file. `"all"` means every
**enabled** flow in dispatcher.json whose `id_kind` is `"conversation"`,
`"survey"` or `"transcript_session"` — adherence's `"management_unit"` and
transcript_events' `"transcript_event"` keep those two out, and a new
conversations_details-sourced flow joins `"all"` as soon as it's declared
there. Every tag is validated (declared, enabled, has endpoints) before any
ids are read. Send either `tag` or `tags`, not both.

### Ids from the contracts process

```json
{"tag": "surveys", "ids_source": "contracts"}
```

Typically sent by the hourly schedule. The run first executes the
[contracts process](#contracts-process) and uses the conversation ids it
finds, grouped by each contract's organization. The process is imported only
for these runs, so other flows don't load polars.

### Ids from the Genesys conversations download

```json
{"tag": "surveys", "ids_source": "conversations_details", "date": "2026-08-13"}
```

A separate process downloads conversation details into
`augusta-nexa-<env>-landing/transacciones/genesys/api/conversations_details/org_id=<N>/year=YYYY/month=MM/day=DD/`.
The run reads that `date`'s files for every `org_id=` folder (`org_id=1` →
`org-1`) and collects ids from each file's `endpoint[]` records — which part
depends on the tag's `id_kind`:

- `"conversation"` — the conversation's own `conversationId`.
- `"survey"` (surveys) — each conversation's `surveys[]` entries with
  a `surveyId`, by that `surveyId`, whatever their `surveyStatus`. Unitary consumes
  `conversations_surveys_result` (`/quality/surveys/{surveyId}`), not the
  conversation itself, so conversations with no surveys (and survey entries
  with no `surveyId`) are skipped.
- `"recording"` (recordings) — the conversation's `conversationId`, only
  for conversations with at least one session whose `recording` is `true`.
  Not part of `"tags": "all"`: every recorded call of a day is a large download.
- `"transcript_session"` (transcripts) — one `{conversationId,
  communicationId}` pair per **recorded voice** participant session on the
  conversation (`participants[].sessions[].sessionId` → `communicationId`,
  kept only when that session's `recording` is `true` and `mediaType` is
  `"voice"`). A conversation with several qualifying sessions yields several
  pairs; its other sessions (ivr, acd routing, ...) have no transcript to
  fetch and are skipped, so they don't multiply the volume the downstream
  Lambdas have to process.

Nothing is transformed or written, and the files are never modified or
deleted: they belong to the download process. Files that can't be read, or
that have no `endpoint` list, are skipped and listed in
`conversations_details.skipped_files`. `date` is required, as `YYYY-MM-DD`.

### Ids from the Genesys management units download

```json
{"tag": "funcionarios_adherencia", "ids_source": "management_unit_list", "date": "2026-08-13"}
```

An alternative to `ids_location`/an S3 event for `funcionarios_adherencia`,
when the management units aren't already grouped by organization in one
file. A separate process downloads the management unit list into
`augusta-nexa-<env>-landing/funcionarios/genesys/api/management_unit_list/org_id=<N>/year=YYYY/month=MM/day=DD/`
-- the same layout as the conversations download. The run reads that
`date`'s files for every `org_id=` folder and collects ids from each
`endpoint[]` record -- which part depends on the tag's `id_kind`:

- `"management_unit"` (funcionarios_adherencia) -- the record's own `id`.
- `"management_unit_schedule"` (funcionarios_programaciones) -- one
  `{managementUnitId, businessUnitId}` pair per record
  (`id` → `managementUnitId`, `businessUnit.id` → `businessUnitId`); records
  with no `businessUnit.id` are skipped.
- `"business_unit"` (transacciones_pronosticos, funcionarios_grupos_planificacion)
  -- each record's `businessUnit.id`, **once per business unit**: several
  management units often share one, and forecasts and planning groups are per
  business unit.

(`management_units.py`). Files that can't be read, or that have no
`endpoint` list, are skipped and listed in
`management_unit_list.skipped_files`. `date` is required, as `YYYY-MM-DD`.

#### One file, from the EventBridge S3 event

```json
{"tags": ["transacciones_pronosticos", "funcionarios_grupos_planificacion"],
 "ids_source": "management_unit_list",
 "ids_location": {"bucket": "augusta-nexa-dev-landing",
                  "key": "funcionarios/genesys/api/management_unit_list/org_id=3/year=2026/month=08/day=13/management_unit_list_2026_08_13.json"}}
```

With `ids_location` (or a raw S3 "Object Created" `detail`) instead of a
`date`, only **that file** is read. Its organization is taken from its
`org_id=` folder, and the payload `date` from its `year=/month=/day=` folders
(unless the event sends its own `date`). A file outside an `org_id=` folder,
or one that isn't readable JSON with an `endpoint` list, fails the run. This
is what the EventBridge rule in [docs/eventbridge/](docs/eventbridge/README.md)
sends each time the download writes a file. It works for every
`management_unit_list` tag (adherence and programaciones too). A tag whose
`id_kind` the download can't feed (e.g. `surveys`) is rejected.

An unknown `ids_source` value fails the run before any file is touched.

### Ids for specific conversations (`unitary_conversations`)

```json
{"tag": "surveys", "ids_source": "unitary_conversations",
 "ids_location": {"bucket": "landing", "key": "transacciones/genesys/unitary_process/<file>.json"}}
```

(or the S3 "Object Created" event for that file, as with `ids_location`). The
unitary process drops a file under
`augusta-nexa-<env>-landing/transacciones/genesys/unitary_process/`:

```json
{"tag": "surveys", "date": "2026-10-14", "organization_id": "org-3",
 "ids": ["<conversationId>", "..."]}
```

(or a list of those). Its `ids` are **conversation ids**: the run looks them up
in that organization's `conversations_details/org_id=<N>/year=/month=/day=/`
folder for `date` and turns them into whatever the tag's `id_kind` needs —
surveyIds (any status) for `surveys`, `{conversationId, communicationId}` pairs for
`transcripts` — so only those conversations are processed, not the whole day.
Several entries for one organization are merged. It works for the id_kinds
conversations_details can feed (`conversation`, `survey`, `transcript_session`);
any other tag is rejected. The file's own `tag` isn't used — the event's is.
Conversations not found in the folder simply produce no ids.

#### Same source, as a CSV

The unitary process can instead leave a **CSV** in the output bucket
(`augusta-nexa-<env>-output`), and the event points at it the same way:

```json
{"tag": "transcripts", "ids_source": "unitary_conversations",
 "ids_location": {"bucket": "output",
                  "key": "transacciones/genesys/unitary_process/transcripts/<file>.csv"}}
```

```csv
conversationId,communicationId,cliente_prefijo,Organizacion
ce7c1e02-...,7AA46369-...,BPP,org-3
e1336a8d-...,41B313FC-...,BDB,org-2
```

Rows are grouped by `Organizacion` into `{conversationId, communicationId}`
pairs and each organization gets its payload as usual; duplicate rows collapse
and rows missing a value are skipped (counted in `unitary_conversations.skipped_rows`).
A CSV only carries conversation/communication ids, so it can feed
`transcripts`, `recordings` (and plain `conversation` tags) but not `surveys`. `cliente_prefijo`
isn't used. A `.csv` key is what selects this; a `.json` key is the format above.

For **recordings** the CSV comes straight off the curated sessions table, with
`conversacion_id` instead of `conversationId` and no `communicationId` (only
transcripts needs that column):

```json
{"tag": "recordings", "ids_source": "unitary_conversations",
 "ids_location": {"bucket": "output",
                  "key": "transacciones/genesys/unitary_process/recordings/<file>.csv"}}
```

```csv
"conversacion_id","cliente_prefijo","Organizacion"
"60edfc6c-...","BDO","org-3"
```

##### Split by `caso_uso_nombre`

When the CSV also has a `caso_uso_nombre` column, each organization gets
**one payload per caso de uso** instead of one, under a subfolder named
after it:

```csv
"conversacion_id","cola_nombre","bucket_nombre","prefix_nombre","cliente_prefijo","caso_uso_nombre","Organizacion"
"6908ae62-...","Q_BDO_SAC_VZ_TRANSFER_BP_SAC","output-transit","/clientes/bdo/sac/operacion/genesys/grabaciones/","BDO","BANCA PERSONAS","org-3"
"1497eaab-...","Q_BDO_SAC_VZ_INB_BE_PLATA","output-transit","/clientes/bdo/sac/operacion/genesys/grabaciones/","BDO","BANCA EMPRESAS","org-3"
```

```
.../payload_request_unitary/recordings/BANCA PERSONAS/org-3.json
.../payload_request_unitary/recordings/BANCA EMPRESAS/org-3.json
```

Each file has only that caso de uso's conversation ids, plus three top-level
fields Download uses to decide where the recordings go: `caso_uso_nombre`,
`bucket_nombre` and `prefix_nombre`, passed exactly as the CSV has them (a
logical bucket name like `output-transit`, a prefix with its leading `/`).
The same three fields also go in that file's response entry. Rules:

- Every row of one caso de uso (within one organization) must name the same
  `bucket_nombre`/`prefix_nombre`, since they decide where its files go. If
  two rows disagree, the run fails rather than picking one.
- A conversation belongs to **one** caso de uso per organization (one
  payload, one download). In a CSV its **first row** wins, so the export
  should be ordered by segment start, like the by-date query below. Later rows
  for it under another caso de uso are dropped and counted in
  `unitary_conversations.rows_in_another_caso_uso`.
- Rows with an empty `caso_uso_nombre` aren't dropped: they go to a
  `CASO_USO_UNKNOWN` folder (`recordings/CASO_USO_UNKNOWN/<org>.json`), with
  whatever `bucket_nombre`/`prefix_nombre` those rows carry (empty if none).
- A `/` in the name becomes `-` in the key, so it can't add a folder level.
  The payload's `caso_uso_nombre` keeps the original.
- The token is still requested once per organization. A failed organization
  is reported once, with all its ids.
- `cola_nombre` and `cliente_prefijo` aren't used.
- A CSV without the column keeps one file per organization, as before.

#### recordings by date, from Athena

```json
{"tag": "recordings", "ids_source": "unitary_conversations", "date": "2026-11-19"}
{"tag": "recordings", "ids_source": "unitary_conversations", "date": "2026-11-19",
 "cliente_prefijo": "BDO", "operacion_prefijo": "SAC", "organization_id": "org-3"}
```

With a `date` and **no file**, the run queries Athena
(`recorded_conversations.py`). The query returns the same columns as the
recordings CSV export (`conversacion_id`, `cola_nombre`, `bucket_nombre`,
`prefix_nombre`, `cliente_prefijo`, `caso_uso_nombre`, `Organizacion`), and its
rows go through the same code as that CSV: one payload per (caso de uso,
organization) with its `bucket_nombre`/`prefix_nombre`,
[as above](#split-by-caso_uso_nombre). It joins:

- `"augusta-nexa-<env>-transacciones-curated"."genesys-conversaciones-sesiones-core"`:
  recorded conversations (`interaccion_grabada = true`) that started that day
  (`conversacion_fecha_inicio`).
- `"augusta-nexa-<env>-transacciones-curated"."genesys-conversaciones-sesiones-segmentos-core"`:
  each conversation's queues (`cola_atencion_id`).
- `"augusta-nexa-<env>-catalogos-curated"."parametrica-core"`: for queues with
  `grabacion_estado = '1'`, their caso de uso, destination bucket/prefix and
  organization (`organizacion_id` `ORG_03` → `org-3`).

Only conversations through a queue the catalog has recordings turned on for
come back. A conversation that went through several of those queues keeps
only its **first** one (earliest segment by `conversaciones_fecha_inicio`,
`ATHENA_SEGMENT_ORDER_COLUMN`), so it lands in a single caso de uso. `cliente_prefijo`, `operacion_prefijo` and `organization_id` are
optional filters. The sessions table's `year=/month=/day=` partitions are the
day the data was *processed*, not the conversation's day, so the query
filters on `conversacion_fecha_inicio` rather than on the partitions. Only
`recordings` can be fed this way. A failed query (or one
still running after 10 minutes, which is then stopped) fails the run; the
query id is in the summary under `unitary_conversations.query_execution_id`.
The Lambda's role needs `athena:StartQueryExecution`/`GetQueryExecution`/
`GetQueryResults`/`StopQueryExecution`, `glue:GetTable`/`GetPartitions` on the
three tables, read on their buckets and write on the workgroup's query results
location.

### Ids from real-time conversation events (`transcript_events`)

```json
{"tag": "transcript_events",
 "organizations": [{"organization_id": "org-1", "ids": ["<event_id>", "..."]}]}
```

`transcript_events`' `id_kind` is `"transcript_event"`, not one of the three
above — its ids aren't read from a whole day's conversations_details
download at all. A separate real-time process writes each Genesys Cloud
conversation event into
`augusta-nexa-<env>-landing/transacciones/genesys/real_time_tmp_events/transcript_events/org_id=<N>/<event_id>.json`
as it happens (no date partitioning), and an SQS-fed Step Function hands this
Lambda the event ids to read for each organization, the same way any other
tag's ids are supplied. For each one, the run reads that file — shaped like
`{"detail": {"eventBody": {"conversationId": ..., "sessionId": ..., ...}}}` —
and resolves it into the same `{conversationId, communicationId}` pair shape
`"transcript_session"` builds from the batch download, feeding the same
`transcript_events_url` endpoint transcripts uses. An event id whose file
can't be read, or that's missing `conversationId`/`sessionId`, is skipped and
listed in `transcript_events.skipped_files`; nothing is deleted.

The same events also arrive through **Firehose**, batched into extensionless
delivery files under
`augusta-nexa-<env>-landing/transacciones/genesys/events/transcript/year=/month=/day=/`
— one JSON record per line:

```json
{"tag": "transcript_events", "organizations": [{"organization_id": "96cd5ccd-1808-419f-9ce4-54691e2aa02e",
 "ids": [{"conversationId": "d6e10ac1-...", "communicationId": "7da3caac-..."}]}]}
```

The file's creation triggers

```json
{"tag": "transcript_events", "ids_source": "unitary_conversations",
 "ids_location": {"bucket": "landing", "key": "transacciones/genesys/events/transcript/year=2026/month=11/day=23/<firehose file>"}}
```

Those records already carry the `{conversationId, communicationId}` pairs, so
no event file is looked up: the pairs are grouped by organization and
de-duplicated. The records name the **Genesys** organization id, mapped to
this Lambda's `org-N` by a **temporary hardcoded** table
(`config.GENESYS_ORGANIZATIONS`):

| Genesys organization id | organization |
|---|---|
| `a96b4397-4a1e-44de-bc1e-0365e163eb39` | `org-1` |
| `432897ee-dad8-4ede-8c64-f489e4c8f8f3` | `org-2` |
| `96cd5ccd-1808-419f-9ce4-54691e2aa02e` | `org-3` |
| `956b5c93-38a7-4087-89a3-da3edf40b138` | `org-4` |

An organization not in the table is skipped and listed in
`unitary_conversations.unknown_organizations`.

## Payload

Each organization gets its own **flat** file — no `"organization"` array to
unpack, so a Step Function can read one file straight into a Map state:

```json
{
  "tag": "funcionarios_adherencia",
  "date": "2026-08-13",
  "organization_id": "org-1",
  "ids": ["<management unit id>", "..."],
  "request_init": {
    "base_url": "https://api.sae1.pure.cloud",
    "url": "/api/v2/workforcemanagement/adherence/historical/bulk",
    "method": "POST",
    "headers": {"Authorization": "Bearer <org-1 token>", "Content-Type": "application/json"},
    "payload": {
      "items": [{"managementUnitId": "{mu_id}", "startDate": "{star_date}", "endDate": "{end_date}",
                 "includeExceptions": true, "includeActuals": true}],
      "timeZone": "America/Bogota"
    },
    "type": "init", "path": "adherence_details", "result_data": "jobId",
    "base_path": "funcionarios/genesys/api", "server_path": "org_id=1/"
  },
  "request_status": {"...": "...", "url": ".../bulk/jobs/{jobId}", "result_data": "status"},
  "failed_organizations": []
}
```

- Only the organization-specific parts are rendered: `base_url` (region) and
  the `Authorization` header (token). Per-id placeholders — `{surveyId}`,
  `{conversationId}`, `{communicationId}`, `{mu_id}`, `{jobId}`,
  `{star_date}`, `{end_date}` — are left for Status/Download to fill per call.
- `date` is `event["date"]` for a run sourced by `conversations_details` or
  `management_unit_list`, otherwise the day the run happened (UTC) — every
  tag's payload carries it, not just the date-driven ones.

transcripts' `entry["ids"]` are `{conversationId, communicationId}` objects
(not plain strings), and its one stage renders straight from them — there's
no preceding call to fill `{communicationId}` from:

```json
{
  "tag": "transcripts",
  "date": "2026-09-21",
  "organization_id": "org-1",
  "ids": [{"conversationId": "79b342f9-...", "communicationId": "5363b9e1-..."}],
  "request_url": {
    "base_url": "https://api.usw2.pure.cloud",
    "url": "/api/v2/speechandtextanalytics/conversations/{conversationId}/communications/{communicationId}/transcripturl",
    "method": "GET",
    "type": "url", "path": "transcripts_url", "result_data": "state"
  },
  "failed_organizations": []
}
```

`funcionarios_programaciones`' `entry["ids"]` are `{managementUnitId,
businessUnitId}` pairs, feeding all three of its stages; `{weekId}` and
`{scheduleId}` aren't in `entry["ids"]` at all -- both stay literal
placeholders for Download to fill in (`{weekId}` from its own "which week"
logic, `{scheduleId}` from `request_context`' own response):

```json
{
  "tag": "funcionarios_programaciones",
  "date": "2026-09-28",
  "organization_id": "org-1",
  "ids": [{"managementUnitId": "db714c5f-...", "businessUnitId": "75cb6459-..."}],
  "request_context": {
    "url": "/api/v2/workforcemanagement/businessunits/{businessUnitId}/weeks/{weekId}/schedules",
    "method": "GET", "type": "unitary", "path": "schedules", "result_data": "id"
  },
  "request_status": {
    "url": "/api/v2/workforcemanagement/businessunits/{businessUnitId}/weeks/{weekId}/schedules/{scheduleId}/agentschedules/query",
    "method": "POST",
    "payload": {"managementUnitId": "{mu_id}"},
    "type": "unitary", "path": "schedules", "result_data": "state"
  },
  "request_activity": {
    "url": "/api/v2/workforcemanagement/businessunits/{businessUnitId}/activitycodes",
    "method": "GET", "type": "unitary", "path": "activity_codes", "result_data": "id"
  },
  "failed_organizations": []
}
```

- Every stage of an organization uses **that organization's** token and region.
- `method`, `type`, `path`, `result_data` and the body come from the endpoint
  definition, so `request_init` is `POST` as `adherence_historical_init` says.
- `body_templante` (the spelling used in the endpoint files) becomes
  `payload`; the correct `body_template` spelling is accepted too.
  `params_template` becomes `params`.
- `server_path` is the server's `relative_path` (`org_id=1/`).
- `base_path` is the prefix the downloaded JSON is saved under, resolved
  through the tag's [dispatcher.json](#dispatcherjson) domain (`base_path` for
  `transacciones`, `base_path_wfm` for `funcionarios`) — a missing config key
  fails the run.
- `failed_organizations` lists, with their ids, every organization that
  couldn't be served in this run for this tag — see [Failures](#failures).

### Response

The handler always returns a **list**, one entry per (tag, organization) pair
that got a file — even a single-tag single-organization run — so a Step
Function Map state can iterate it the same way regardless of how many tags or
organizations were involved. It's where the payload was written, never the
payload itself (a day of conversations can exceed the Step Functions 256 KB
state limit):

```json
[
  {
    "bucket": "augusta-nexa-dev-logs",
    "payload_location": "transacciones/genesys/api/payload_request_unitary/surveys/org-1.json",
    "organization_id": "org-1",
    "stages": ["request_context"],
    "failed_organizations": [{"organization_id": "org-9", "id_count": 12, "error": "no servers entry for org_9"}],
    "tag": "surveys"
  }
]
```

- `payload_location` is the object key (prefix and file name) inside `bucket`.
- **No execution id anywhere.** The key is fixed per (tag, organization), so
  Status/Download always read the same, latest location, and each run
  **overwrites** the previous payload for that pair — there's no history to
  clean up. The Lambda request id still exists (`_context.aws_request_id`)
  but only for the logged run summary, not the file path.
- `failed_organizations` here gives an id **count**; the payload file (above)
  lists the actual ids.
- The detailed run summary (execution id, ids per organization, the contracts
  or conversations-download counts) is logged as `Run summary: {...}` in
  CloudWatch.

### Where it's written

`s3://augusta-nexa-<env>-logs/transacciones/genesys/api/payload_request_unitary/<tag>/<organization_id>.json`

(`<tag>/<caso_uso_nombre>/<organization_id>.json` for a recordings CSV with
[`caso_uso_nombre`](#split-by-caso_uso_nombre).)

Fixed per (tag, organization) — not per execution — so Status/Download always
know where to look without being told an execution id, and a run for the same
tag and organization simply replaces the previous payload. Pass each
response's `bucket` + `payload_location` to the next states instead of
rebuilding the key.

### Failures

- An unknown or disabled tag (not in `dispatcher.json`, or `enabled: false`),
  a tag with no endpoints, both `tag` and `tags`, `tags` that isn't `"all"` or
  a list of names, or `"all"` with no enabled conversation flow → the
  invocation fails **before** any ids are read (or, for the contracts process,
  before any source file is deleted).
- An organization with no `servers` entry, or whose token can't be obtained →
  gets **no payload file at all**, for any tag. Every other organization's
  file for that tag lists it under `failed_organizations` **with its ids**,
  and the response gives its `id_count`. With the contracts process the
  source files are already deleted at that point, so the payload file is
  where those ids survive.
- No ids at all → no payload files are written, and Genesys isn't called.

## Contracts process

Every `.json` under `CONTRACTS_PREFIX` is a contract, one per provider and
operation (`bdo/sac`, `pel/sac`, `bpp/cob`); `CONTRACT_KEY` pins a run to one.
Each contract runs independently:

1. Read the JSON files under its `source.prefix_pattern` in
   `augusta-nexa-<env>-providers-landing`. Unreadable files are skipped and
   left in place.
2. Rename, cast and transform the columns per the contract, then deduplicate.
3. Compute the `technical_columns` and split the rows into `output_core` (one
   row per conversation) and `output_atts` (one row per business column).
4. Write both as Hive-partitioned parquet to `augusta-nexa-<env>-refined`:
   `<prefix>/cliente_prefijo=<X>/operacion_prefijo=<Y>/year=YYYY/month=MM/day=DD/<output_name_file>_<timestamp>.parquet`.
5. Delete the source files that were processed.

The conversation ids are grouped by each contract's
`genesys_cloud_organization`, so contracts sharing an organization share one
entry and one token. A contract that fails is listed in
`contracts.failed_contracts` and keeps its source files, because deletion is
the last step; the other contracts still run. The response includes a
`contracts` summary with each contract's file counts and parquet keys.

Known gaps in the contract itself:

- `archivo_fecha_id` is listed in `output_atts.technical_col_keep` but has no
  `technical_columns` entry in the original contract. The test fixture adds one
  (`calculus_type: file_landing_date`); the contract in S3 needs the same.
- `gestion_tipo` / `gestion_canal` are kept in `output_core` without a
  `technical_columns` entry, so they're written as empty string columns.

## Tokens

`token_manager.py` resolves one token per organization: `servers[org_N]` gives
the region, `relative_path` and the `oauth` secret name; Secrets Manager gives
`client_id`/`client_secret`. Tokens are cached in DynamoDB through the
**runtime-control layer** (`runtime_control`) under the dataset
`<base_path>/<relative_path>`, and re-minted only within 15 minutes of expiry.
That key always uses `config.output.base_path`, even for `funcionarios` flows
whose output goes under `base_path_wfm`: tokens are per organization, so a
per-domain key would miss the cached token and mint a second one.
`runtime_control` is imported lazily, so the code imports and tests run
without the layer.

## Environment variables

All optional.

| Variable | Default | Purpose |
|---|---|---|
| `ENV_PREFIX` → `ENVIRONMENT` → `PROFILE` → `STACK_ID` | `dev` | Environment token (`dev`/`stg`/`pro`), first one set wins. The pipeline sets `ENVIRONMENT`/`STACK_ID`, not `ENV_PREFIX`. |
| `RESOURCES_BUCKET` | `augusta-nexa-<env>-resources` | Holds `core.json` and the endpoint files. Logical or full name. |
| `CORE_CONFIG_KEY` | `params/genesys/api/core.json` | Endpoint catalog. |
| `DISPATCHER_CONFIG_KEY` | `params/genesys/api/dispatcher.json` | The [flow allowlist/domain config](#dispatcherjson). |
| `ENDPOINT_GROUPS` | `unitary,status` | Which `core.json` groups to load. Others (daily/ondemand/actions) are never read. |
| `PAYLOAD_LOG_BUCKET` | `augusta-nexa-<env>-logs` | Logical or full name. |
| `PAYLOAD_LOG_KEY_TEMPLATE` | `transacciones/genesys/api/payload_request_unitary/{tag}/{organization_id}.json` | Fixed per (tag, organization) — no execution id — so each run overwrites the previous payload for that pair. Keep `{organization_id}` in any override, or different organizations will overwrite each other's file. |
| `API_GENESYS_PARAMS` | `/augusta-nexa-<env>/genesys/api` | SSM path for `connection`/`servers`/`config`; OAuth secrets share the prefix. |
| `REGION` | `us-east-2` | SSM / Secrets Manager region. |
| `RESOURCE_NAME` | `augusta-nexa-<env>-genesys-api-unitary-request` | Name in the runtime-control log (token cache). |
| `CONTRACTS_PREFIX` | `contracts/entrada/transacciones/empatia/transcripciones/` | Contracts process: every `.json` under it is a contract. |
| `CONTRACT_KEY` | *(unset)* | Contracts process: pin the run to this one contract. |
| `CONVERSATIONS_DETAILS_BUCKET` | `augusta-nexa-<env>-landing` | Conversations-download source: the bucket it writes to. Logical or full name. |
| `CONVERSATIONS_DETAILS_PREFIX` | `transacciones/genesys/api/conversations_details/` | The folder holding the `org_id=<N>/year=/month=/day=` partitions. |
| `CONVERSATIONS_EVENTS_BUCKET` | `augusta-nexa-<env>-landing` | `transcript_events` source: the bucket the real-time event process writes to. Logical or full name. |
| `CONVERSATIONS_EVENTS_PREFIX` | `transacciones/genesys/real_time_tmp_events/transcript_events/` | The folder holding the `org_id=<N>/<event_id>.json` files (no date partitioning). |
| `MANAGEMENT_UNIT_LIST_BUCKET` | `augusta-nexa-<env>-landing` | `management_unit_list` source: the bucket the Genesys management units download writes to. Logical or full name. |
| `MANAGEMENT_UNIT_LIST_PREFIX` | `funcionarios/genesys/api/management_unit_list/` | The folder holding the `org_id=<N>/year=/month=/day=` partitions. |
| `ATHENA_DATABASE` | `augusta-nexa-<env>-transacciones-curated` | recordings by date: the Glue database queried. |
| `ATHENA_TABLE` | `genesys-conversaciones-sesiones-core` | recordings by date: the curated sessions table. |
| `ATHENA_WORKGROUP` | `primary` | recordings by date: the Athena workgroup. |
| `ATHENA_OUTPUT_LOCATION` | *(unset)* | recordings by date: an `s3://` query results location; unset uses the workgroup's own. |
| `ATHENA_SEGMENTS_TABLE` | `genesys-conversaciones-sesiones-segmentos-core` | recordings by date: the segments table (in `ATHENA_DATABASE`), for each conversation's queues. |
| `ATHENA_CATALOG_DATABASE` | `augusta-nexa-<env>-catalogos-curated` | recordings by date: the database of the parametric catalog. |
| `ATHENA_SEGMENT_ORDER_COLUMN` | `conversaciones_fecha_inicio` | recordings by date: the segments-table column that orders a conversation's queues; its first queue with recordings on decides its caso de uso. Must be a plain column name. |
| `ATHENA_CATALOG_TABLE` | `parametrica-core` | recordings by date: the parametric catalog (queue → caso de uso, bucket/prefix, organization). |

## Deployment

- Handler: `src.main.handler`, Python 3.13.
- Package from [requirements-lambda.txt](requirements-lambda.txt) (`boto3`,
  `requests`).
- Layers: `augusta-nexa-<env>-runtime-control`, plus the polars layer
  ([layers/polars](layers/polars/requirements.txt), `polars-lts-cpu`) for runs
  with `"ids_source": "contracts"`. The layer has to be built for Lambda's
  Linux x86_64 / Python 3.13, not the machine running pip:

  ```bash
  pip install -r layers/polars/requirements.txt --platform manylinux2014_x86_64 --python-version 3.13 --implementation cp --abi cp313 --only-binary=:all: -t layers/polars/build/python
  ```
- IAM:
  - `s3:GetObject` on the resources bucket and on wherever ids files land
  - `s3:PutObject` on `augusta-nexa-<env>-logs/*`
  - contracts process: `s3:ListBucket` on the resources bucket (contract
    discovery); `s3:ListBucket`, `s3:GetObject` and `s3:DeleteObject` on
    `augusta-nexa-<env>-providers-landing`; `s3:PutObject` on
    `augusta-nexa-<env>-refined/*`
  - conversations-download source: `s3:ListBucket` and `s3:GetObject` on
    `augusta-nexa-<env>-landing` (read-only)
  - `ssm:GetParametersByPath` on `/augusta-nexa-<env>/genesys/api/*`
  - `secretsmanager:ListSecrets` (`*`) and `secretsmanager:GetSecretValue` on that prefix
  - whatever `runtime_control` needs on `augusta-nexa-<env>-runtime-data`

## Testing in the AWS console

[events/](events/README.md) has one test event per use case (surveys, conversations
download, several tags, contracts, adherence, EventBridge S3, and the error
cases), with what each one touches and what it should return.

## Development

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt
.venv/Scripts/python -m pytest --cov=src --cov-report=term-missing
.venv/Scripts/python -m black src/ test/
.venv/Scripts/python -m flake8 src/ test/
```

Tests use moto for S3/SSM/Secrets Manager and stub the token lookup — no AWS
credentials or network needed. `test/fixtures/` holds the endpoint files
(`unitary.json` with the per-management-unit adherence config, `status.json`,
`jobs.json`), the BDO `transcripcion.json` contract and two sample
transcriptions.

## Open items

- **Who sends the adherence init.** Something has to send the init `POST`,
  filling `{mu_id}`, `{star_date}` and `{end_date}`, before Status can poll the
  `jobId`. This Lambda only builds the templates.
- **Bulk job limits.** Adherence runs one bulk job per management unit.
  `userIds` is left out, which per the Genesys SDK model
  `WfmHistoricalAdherenceBulkItem` queries every user in the unit. Not yet
  confirmed: the maximum `items` per job, the maximum date range per item, and
  how many jobs can run at once per organization. Check them before long
  backfills or grouping several units into one job. The body matches the
  model: required `items` (each with required `managementUnitId`, `startDate`,
  `endDate` in ISO-8601, and optional `includeExceptions`, `includeActuals`)
  and a required olson `timeZone`. Results come back as UTC timestamps.
- **Status polling identity.** Genesys documents the bulk job status endpoint
  as *"only the user who started the operation can query the status"*, so
  Unitary Status must poll with the same organization's OAuth client that
  sent the init. The per-organization tokens in the payload do that.
- **Tokens at rest.** The payload embeds bearer tokens, so they're stored in the
  logs bucket and in Step Functions execution history for ~24h.
- **OAuth credentials in the query string.** The token exchange sends
  `client_id`/`client_secret` as query parameters (`params=`) rather than a
  form body, carried over from the original client. Query strings tend to end
  up in proxy and access logs.
