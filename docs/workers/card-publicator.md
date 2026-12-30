# Card publicator

Consumes NC messages from RabbitMQ, builds an OpFab card for each one, and
publishes it.

- **Entry point:** `card_publicator/worker.py`
- **Input:** RabbitMQ queue `opcoord.cards.publish` (setting `RMQ_QUEUE_IN`)
- **Output:** a card posted to OpFab, plus a JSON copy in MinIO when S3 storage is enabled
- **Talks to:** RabbitMQ, Elasticsearch, OperatorFabric, MinIO

## Message contract

The message body is the NC RDF/XML document. These AMQP headers are read:

| Header | Required | Used for |
|---|---|---|
| `message-type` | yes | Profile selection: `SAR` or `RAS` (case-insensitive) |
| `scenario-time` | yes | SAR: the card period, the hour around this time (`startDate` 23:00, `endDate` 23:59 for 23:30) |
| `message-id` | no | Part of `processInstanceId`; generated when missing |
| `time-horizon` | no | `processInstanceId` and the feed title `timeHorizon` parameter |
| `run-id` | no | `processInstanceId` and the feed title `runId` parameter |
| `version` | no | `processInstanceId` |

`processInstanceId` is `{time-horizon}_{run-id}_{version}_{message-id}`. When
`time-horizon` or `run-id` are missing, `timeHorizon` and `runId` fall back to
`FullModel.wasGeneratedBy` (for example `CSA-1D-00-RAS`).

## Processing steps

[`RootPublicationHandler.handle`](../reference/card_publicator/handlers.md#card_publicator.handlers.RootPublicationHandler.handle)
runs these steps:

1. **Build.** `CardFactory` picks the SAR or RAS builder. The builder converts the
   RDF/XML to JSON and fills the static fields from `cards.yaml`.
2. **Enrich.** `CardDataEnricher` detects the profile from `FullModel`, loads
   the reference documents it needs from Elasticsearch into temporary caches,
   and adds names and operators to each result or schedule:

    | Index (default) | Adds |
    |---|---|
    | `config-areas` | Area and party names from EIC codes |
    | `csa-contingencies*` | `ContingencyName`, `ContingencyType`, `ContingencyOperatorEIC`/`Name` |
    | `csa-remedial-actions*` | `RemedialActionName`, `RemedialActionKind`, `RemedialActionOperatorEIC`/`Name` |
    | `csa-branch-results-*` | RAS only: `violations`, the loading violations for the schedule's contingency |

    Contingencies and remedial actions are loaded once per element, from its
    newest file in the period: with hourly input files, a full day would
    otherwise exceed the query limit.

    With `PUBLICATOR_ENRICHMENT_STRICT=true`, a missing reference field raises
    and the message is rejected. Otherwise the field is left out, a warning
    is logged, and the card is still published.

3. **Feed parameters.** `title.parameters` get `timeHorizon` and `runId`
   (for example `ID` and `08`); `summary.parameters` get `start`, `end` and
   `zone`, the card's period in Central European time (for example
   `2026-10-13 10:00`, `2026-10-13 10:59`, `CEST`). Every bundle's `i18n.json`
   uses the same pattern: title `{task} | {process} | {card type} | {{timeHorizon}}-{{runId}}`
   (e.g. `CSA | CROSA | SAR | ID-08`), summary `{{start}} - {{end}} {{zone}}`.
4. **Result in the summary (SAR only).** `summary.parameters.result` gets the current
   (loading) violations in one line, for example
   `10 violations · max 185% · Latvia 8, Lithuania 2` or `No violations`.
   Voltage violations are not counted there; they stay in the card data. SAR cards use the summary key `crosa.resultSummary`,
   `{{result}} | {{start}} - {{end}} {{zone}}`. The severity follows the
   result, as set in `sar_severity` in `cards.yaml` (`INFORMATION` with violations,
   `COMPLIANT` without). SAR cards are tagged with their run and Central
   European business day, for example `["SAR 1D-00", "2026-12-01"]`: the feed
   groups cards with identical tags (`feed.enableGroupedCards`), and Archives
   and Logging filter on the run tag.
5. **Routing (RAS only).** `entityRecipients` are set to the publisher and the
   remedial action's operating TSO; `entitiesAllowedToRespond` and
   `entitiesRequiredToRespond` to that TSO alone.
6. **Publish.** The card is posted to OpFab, then archived as
   `opcoord/cards/<card id>.json` in the `PUBLICATOR_S3_BUCKET_NAME` bucket.

## Local test harness

Running `card_publicator/handlers.py` directly starts a local harness
(`_run_local_harness`). It is not used by the deployed worker. It reads NC XML
files from `tests/local/xml/` and reads and writes built cards in
`tests/local/payload/`; `tests/local/` is gitignored, so local fixtures are
never committed.

- `TEST_MODE = "BUILD"` builds a card from a local NC XML file, faking the
  RabbitMQ headers from the file's `FullModel`, and can save the result as JSON.
- `TEST_MODE = "PREBUILT"` publishes an already-built card JSON.
- `TEST_PUBLISH = False` builds without calling OpFab.

`card_publicator/enrichment.py` can also be run on its own to enrich an NC XML
file without publishing.
