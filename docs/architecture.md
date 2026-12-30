# Architecture

Three workers sit between the CSA processes and OperatorFabric (OpFab). The
card publicator turns SAR and RAS messages into cards, the card retriever
copies every card OpFab emits into Elasticsearch, and the business data
exchange loads the CSA input lists into OpFab once a day.

## Data flow

![Architecture diagram](opfab-architecture.drawio.svg)

The diagram is a draw.io file: open `docs/opfab-architecture.drawio.svg` in
draw.io (or the VS Code Draw.io Integration extension) to edit it, and the
picture is saved with it.

The dotted MinIO copy is on by default and can be switched off
(`PUBLICATOR_ENABLE_S3_CONTENT_STORAGE`); the dashed AUTO-ACK is off by default. The workers never talk to each
other: RabbitMQ, OpFab and Elasticsearch are the only links between them.

## Interfaces

| Worker | Reads | Writes |
|---|---|---|
| Card publicator | RabbitMQ `opcoord.cards.publish`; Elasticsearch `config-areas`, `csa-contingencies*`, `csa-remedial-actions*`, `csa-branch-results-*` | OpFab `POST /cardspub/cards`; MinIO `opcoord/cards/<card id>.json` |
| Card retriever | RabbitMQ `opcoord.cards.retrieve.elastic-storage`, bound to the OpFab exchanges `card` and `ack` | Elasticsearch `RETRIEVER_CARDS_INDEX` (default `opcoord-cards`); with auto-acknowledgement on, OpFab `POST /cardspub/cards/userAcknowledgement/<card uid>` |
| Business data exchange | Elasticsearch `csa-contingencies*`, `csa-assessed-elements*`, `csa-remedial-actions*`; OpFab `GET /businessconfig/businessData` | OpFab `/businessconfig/businessData/<dataset>_<business day>`, and deletes resources older than `EXCHANGE_RETENTION_DAYS` (default 2) |

Every call to OpFab carries a token for the worker's OpFab user, taken from
`/auth/token` and refreshed when it expires
([`integrations.opfab`](reference/integrations/opfab.md)). Settings for all of
the above: [Configuration](configuration.md).

The CSA indices belong to CSA. The workers only read them, so a change to
their content (field names, version numbering, consistency status) has to be
matched in `card_publicator/enrichment.py` and
`business_data_exchange/settings.py`.

## Workers

Every worker has the same layout:

| File | Role |
|---|---|
| `worker.py` | Entry point. Sets up logging, then starts a RabbitMQ consumer (or runs once, for the scheduled job). |
| `handlers.py` | The business logic. The consumer calls the handler's `handle(message, properties)` for every message. |
| `settings.py` | Pydantic settings read from environment variables. See [Configuration](configuration.md). |

The two consumers use [`integrations.rmq.RMQConsumer`](reference/integrations/rmq.md#integrations.rmq.RMQConsumer).
It runs each message on a thread pool with a prefetch of 1, acknowledges
it when every handler succeeds, and **rejects it without requeueing** when a
handler raises. A failed message is therefore dropped (or dead-lettered, if
the queue is set up for it) and is not retried.

The business data exchange runs once and exits with status 1 on failure. It
is scheduled from outside, once a day after the CSA consistency check and
before the day-ahead security analysis.

## Card life cycle

A card is built in two stages. Knowing which stage owns which field explains
most "why does the card look like this" questions.

**1. Publish time**, in the card publicator. The result is frozen into the card:

1. [`builders.py`](reference/card_publicator/builders.md) converts
   the NC RDF/XML to JSON with `rdf_converter.py` and applies the static
   fields for the profile from `card_publicator/cards.yaml` (process, state,
   severity, i18n keys, recipients).
2. [`enrichment.py`](reference/card_publicator/enrichment.md)
   adds reference data from Elasticsearch: area and party names, contingency
   and remedial action names and operators, and for RAS the loading
   violations of its contingency, taken from the branch results.
3. [`handlers.py`](reference/card_publicator/handlers.md) sets the
   `timeHorizon`/`runId` parameters on `title` and `start`/`end`/`zone` on
   `summary`. For SAR, the builder then adds the result (`result` parameter,
   severity) and the run and business day tags; for RAS, it applies the
   routing to the operating TSO. The handler posts the card.

**2. Render time**, in the OpFab UI, on every display:

- `title.key` and `summary.key` are looked up in the deployed bundle's
  `i18n.json`, and `{{name}}` tokens are filled from `parameters`.
- The bundle's Handlebars template renders the opened card from `card.data`.

!!! warning "Keep payload and bundle in sync"
    The i18n `key`, the parameter names, `process`, `state` and
    `processVersion` must match between `cards.yaml`/`handlers.py` and the
    deployed bundle. A mismatch does not fail publication; the card just
    renders with missing text or is not shown.

## Card profiles

| Profile | `process` / `state` | Recipients | Severity | Dates |
|---|---|---|---|---|
| SAR | `crosa` / `sar` | `entityRecipients`: the RCC and the three Baltic TSOs | `INFORMATION` with current violations, `COMPLIANT` without | `startDate`/`endDate`: the hour around the `scenario-time` header, 23:00 to 23:59 for 23:30, because OpFab counts midnight in both days |
| RAS | `ra_coordination` / `proposed` | `entityRecipients`: the publisher and the TSO operating the remedial action, which must respond | `ACTION` | `startDate`/`endDate` from the schedule's `FullModel` |

Both profiles use `processVersion` `2` and publisher type `ENTITY`. SAR cards
of one run and business day share their tags, so the feed groups them into
one entry. RAS cards keep their child cards (the TSO answers) when they are
updated.

A RAS message must contain exactly one `RemedialActionSchedule`. The target TSO
is the `RemedialActionOperatorEIC` that enrichment resolves for it.

## Cards in Elasticsearch

The card retriever stores each card event under its `cardId`, so a card sent
again replaces its earlier document. Acknowledgement events (`ACK`, `UNACK`)
are stored as documents of their own, with the id
`<cardId>_['<entity>', ...]`. Details: [Card retriever](workers/card-retriever.md).

[`card_retriever.acks`](reference/card_retriever/acks.md) can instead keep
one acknowledgement status per card document. That path is in the code but
not called by the handler at the moment.
