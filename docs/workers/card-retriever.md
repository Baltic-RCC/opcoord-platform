# Card retriever

Stores OpFab card and acknowledgement events in Elasticsearch, so cards can be
searched and reported on outside OpFab.

- **Entry point:** `card_retriever/worker.py`
- **Input:** RabbitMQ queue `opcoord.cards.retrieve.elastic-storage` (setting `RMQ_QUEUE_IN`),
  bound to the OpFab exchanges `card` and `ack`
- **Output:** Elasticsearch documents in `RETRIEVER_CARDS_INDEX`: one per card,
  and one per acknowledgement event
- **Talks to:** RabbitMQ, Elasticsearch, and OpFab only when the optional auto-acknowledgement is on

## Processing

[`RootRetrievingHandler.handle`](../reference/card_retriever/handlers.md#card_retriever.handlers.RootRetrievingHandler.handle)
parses the message body as JSON and indexes it in `RETRIEVER_CARDS_INDEX`, as
given (no date suffix is added). The document id depends on the event type:

| Event `type` | Document id | Effect |
|---|---|---|
| `ADD`, `UPDATE`, `DELETE` | `cardId` | A card sent again replaces its earlier document |
| `ACK`, `UNACK` | `cardId`, `_`, then the `entitiesAcks` list as Python prints it, for example `<cardId>_['ENTITY_A']` | One document per acknowledging entity set; a repeat of the same event replaces it, and an `UNACK` replaces the `ACK` of the same entities |

To see whether an entity acknowledged a card, search the acknowledgement
documents of that `cardId`.

## Acknowledgement status per card

[`card_retriever.acks`](../reference/card_retriever/acks.md) can keep one
`acks` block (acknowledged, not acknowledged, times) on each card document
instead. The handler does not call it at the moment: card documents carry no
`acks` block.

The optional auto-acknowledgement (`RETRIEVER_AUTO_ACK=true`) still uses it.
It searches `<RETRIEVER_CARDS_INDEX>-*` for card documents with an `acks`
block, so it acknowledges nothing while the handler writes neither the block
nor such indices. Settings: [Configuration](../configuration.md#card-retriever-retriever_).

## RabbitMQ binding

The worker does not create its queue or bindings. The queue is bound to the
OpFab exchanges `card` and `ack` in RabbitMQ.
