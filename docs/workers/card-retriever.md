# Card retriever

Stores OpFab cards in Elasticsearch so they can be searched and reported on
outside OpFab.

- **Entry point:** `card_retriever/worker.py`
- **Input:** RabbitMQ queue `opcoord.cards.retrieve.elastic-storage` (setting `RMQ_QUEUE_IN`),
  bound to the OpFab exchanges `card` and `ack`
- **Output:** one Elasticsearch document per card in `RETRIEVER_CARDS_INDEX`, with its
  acknowledgements; SAR acknowledgements per TSO in `RETRIEVER_REPORTS_INDEX`
- **Talks to:** RabbitMQ, Elasticsearch

## Processing

[`RootRetrievingHandler.handle`](../reference/card_retriever/handlers.md#card_retriever.handlers.RootRetrievingHandler.handle)
parses the message body as JSON and routes it by its `type`.

**Card events** (`ADD`, `UPDATE`, `DELETE`, from the `card` exchange) are
indexed with the card's `cardId` as the document id. A card that is sent
again therefore overwrites its earlier document instead of creating a
duplicate.

**Acknowledgement events** (`ACK`, `UNACK`, from the `ack` exchange) have no
`card` field, so they are never stored as a card document and cannot replace
one. OpFab sends them as
`{"type", "cardId", "cardUid", "entitiesAcks"}`, where `entitiesAcks` holds
only the entities of that one acknowledgement. The message has no time, so
all times below are when the retriever handled the event.

[`handle_ack`](../reference/card_retriever/handlers.md#card_retriever.handlers.RootRetrievingHandler.handle_ack)
stores each event in two places, with the same time. Both are tried even if
one fails; the failure is then logged and the message rejected.

### On the card document

For a card of any process, the event updates the `acks` block of the card's
document in `RETRIEVER_CARDS_INDEX` (all monthly indices, so a card
acknowledged in the next month is found too). Only `acks` changes:

```json
"acks": {
  "entities": ["10X1001A1001A55Y"],
  "pending": ["38X-BALTIC-RSC-H", "10X1001A1001A39W", "10X1001A1001B54W"],
  "acknowledged_at": { "10X1001A1001A55Y": "2026-11-26T06:36:40+00:00" },
  "last_event": "ACK",
  "last_event_at": "2026-11-26T06:36:40+00:00"
}
```

| Field | Meaning |
|---|---|
| `entities` | Entities that acknowledged the card |
| `pending` | Recipients (`card.entityRecipients`) that have not acknowledged |
| `acknowledged_at.<entity>` | First acknowledgement of that entity; `null` after `UNACK` |
| `last_event`, `last_event_at` | Latest event and when it was handled |

Two acknowledgements of one card can be handled at the same time, so the
update only applies to the version of the document it read, and is retried
(up to 3 times) when the document changed in between. A later card event of
the same card (`UPDATE`) replaces the whole document, `acks` included. SAR
cards are not updated: a rerun publishes a new card.

### On the SAR acknowledgement documents

For SAR cards (process `crosa`) the event also updates the
`sar_ack` documents that CSA writes to `RETRIEVER_REPORTS_INDEX` (one per TSO,
`acknowledged: false`) right after it publishes the SAR:

| Field | Set to |
|---|---|
| `acknowledged` | `true` on `ACK`, `false` on `UNACK` |
| `acknowledged_at`, `ack_delay_min` | first acknowledgement time and minutes since `sar_sent_at`; cleared on `UNACK` |
| `last_ack_event`, `last_ack_event_at` | latest event and when it was processed |
| `sar_card_id` | OpFab card id |

The documents are matched by `sar_message_id`: the SAR `message-id` header,
which the card publicator puts at the end of the card id
(`crosa.<time horizon>_<run id>_<version>_<message id>`). Only the TSOs named in
`entitiesAcks` are updated; other entities (such as the RCC) are skipped. The
retriever never creates these documents.

The code is in [`card_retriever/acks.py`](../reference/card_retriever/acks.md).

## RabbitMQ binding

The worker does not create its queue or bindings. Like the `card` binding, the
binding of `opcoord.cards.retrieve.elastic-storage` to the OpFab exchange `ack`
(vhost `opfab`) is added in RabbitMQ.

!!! warning
    Add the `ack` binding only after this retriever version is deployed. An
    older retriever stores every message as a card document with the card id
    as the document id, so ACK messages would replace the card documents.
