# Card retriever

Stores OpFab cards in Elasticsearch, with their acknowledgement status, so they can be searched and reported on
outside OpFab.

- **Entry point:** `card_retriever/worker.py`
- **Input:** RabbitMQ queue `opcoord.cards.retrieve.elastic-storage` (setting `RMQ_QUEUE_IN`),
  bound to the OpFab exchanges `card` and `ack`
- **Output:** one Elasticsearch document per card in `RETRIEVER_CARDS_INDEX`, with an `acks` status
- **Talks to:** RabbitMQ, Elasticsearch, and OpFab only when the optional auto-acknowledgement is on

## Processing

[`RootRetrievingHandler.handle`](../reference/card_retriever/handlers.md#card_retriever.handlers.RootRetrievingHandler.handle)
parses the message body as JSON. The acknowledgement logic is in
[`card_retriever/acks.py`](../reference/card_retriever/acks.md).

- **Card events** (`ADD`, `UPDATE`, `DELETE`, exchange `card`) are indexed with the card's `cardId` as the document
  id, so a card that is sent again overwrites its earlier document instead of creating a duplicate. The document
  gets the card's `acks` status.
- **Acknowledgement events** (`ACK`, `UNACK`, exchange `ack`) are sent when a user acknowledges a card for their
  entities, or cancels it. They hold only the entities of that one acknowledgement, so they only update the `acks`
  status of the card. The feed's "acknowledge all" sends one event per card, so it updates every card.

## Acknowledgement status

```json
"acks": {
  "acknowledged": ["ENTITY_A"],
  "not_acknowledged": ["ENTITY_B", "ENTITY_C"],
  "acknowledged_at": { "ENTITY_A": "2026-12-02T08:15:00+00:00" },
  "auto_acknowledged": []
}
```

| Field | Meaning |
|---|---|
| `acknowledged` | Entities that acknowledged the card |
| `not_acknowledged` | Entities that did not. Every entity recipient of the card (`card.entityRecipients`), except the card publisher, is in one of the two lists |
| `acknowledged_at` | First acknowledgement time per entity (when the retriever handled it; the event has no time). `null` when unknown |
| `auto_acknowledged` | Entities acknowledged by the auto-acknowledgement, not by a user |

Which cards get a status:

- **Response cards never do.** A response to a card (a child card, with `card.parentCardId`) is an answer, not
  something to acknowledge. It is stored as its own document, without `acks`.
- **Only the tracked processes do.** `RETRIEVER_ACK_PROCESSES` lists them, for example `'["process_a"]'`. Empty (the
  default) means all processes. Leave out the processes whose cards cannot be acknowledged
  (`acknowledgmentAllowed: "Never"` in their bundle), otherwise their cards always look not acknowledged.

An untracked card has no `acks` block, its acknowledgement events are ignored, and the auto-acknowledgement never
touches it.

Examples in Kibana:

- Cards not acknowledged by every entity: `acks.not_acknowledged : *`
- Cards that one entity has not acknowledged: `acks.not_acknowledged : "ENTITY_B"`

### Robustness

- **Several writers.** Each change reads the document and writes it only if nobody changed it in between,
  otherwise it reads it again (up to 3 times). Retriever replicas and the auto-acknowledgement never overwrite each
  other.
- **Repeated events.** An event delivered twice changes nothing; the first acknowledgement time is kept.
- **Card updates.** OpFab resets acknowledgements on an `UPDATE`, unless the card keeps them
  (`KEEP_EXISTING_ACKS_AND_READS`). The status follows: kept acknowledgements stay with their times.
- **Card deletion or expiry.** A `DELETE` keeps the last status of the card.
- **Monthly indices.** The card is looked up in `<RETRIEVER_CARDS_INDEX>-*`. A card updated in a later month has a
  document in both months, and both are updated.
- **Older cards.** A card stored before acknowledgements were tracked starts from the acknowledgements stored with
  it.

## Auto-acknowledgement (optional)

Off by default. With `RETRIEVER_AUTO_ACK=true`, a background thread of the retriever runs every
`RETRIEVER_AUTO_ACK_INTERVAL_MINUTES` (default 60):

1. It finds the tracked cards whose `card.startDate` was the previous day, in `RETRIEVER_AUTO_ACK_TIMEZONE` (default
   `UTC`), and that some entities did not acknowledge.
2. It acknowledges each card in OpFab for those entities, as the OpFab user of the `OPFAB_` settings.
3. It lists those entities in `acks.auto_acknowledged`. OpFab then sends the usual `ACK` event, which changes
   nothing more.

The OpFab user must be a member of those entities, otherwise OpFab rejects the acknowledgement. A failure is logged
and the card is tried again at the next run. The thread never stops or slows the storing of cards.

To remove the feature, delete `AutoAck` and `start_auto_ack` in `card_retriever/acks.py`, the `auto_ack_*`
settings in `card_retriever/settings.py` and their lines in `card_retriever/worker.py`.

## RabbitMQ binding

The worker does not create its queue or bindings. Like the `card` binding, the
binding of `opcoord.cards.retrieve.elastic-storage` to the OpFab exchange `ack`
is added in RabbitMQ.

!!! warning
    Add the `ack` binding only after this retriever version is deployed. An
    older retriever stores every message as a card document with the card id
    as the document id, so ACK messages would replace the card documents.
