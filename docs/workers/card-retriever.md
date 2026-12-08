# Card retriever

Stores OpFab cards in Elasticsearch, with their acknowledgement status, so they
can be searched and reported on outside OpFab.

- **Entry point:** `card_retriever/worker.py`
- **Input:** RabbitMQ queue `opcoord.cards.retrieve.elastic-storage` (setting `RMQ_QUEUE_IN`),
  bound to the OpFab exchanges `card` and `ack`
- **Output:** one Elasticsearch document per card in `RETRIEVER_CARDS_INDEX`, with an `acks` status
- **Talks to:** RabbitMQ, Elasticsearch, and OpFab only when the optional auto-acknowledgement is on

## Processing

[`RootRetrievingHandler.handle`](../reference/card_retriever/handlers.md#card_retriever.handlers.RootRetrievingHandler.handle)
parses the message body as card JSON and indexes it with the card's `cardId`
as the document id. A card that is sent again therefore overwrites its earlier
document instead of creating a duplicate.

Acknowledgement events (`ACK`, `UNACK`) only update the `acks` status of their
card. The status and the optional auto-acknowledgement are described in
[`card_retriever.acks`](../reference/card_retriever/acks.md), their settings in
[Configuration](../configuration.md#card-retriever-retriever_).

## RabbitMQ binding

The worker does not create its queue or bindings. The binding of
`opcoord.cards.retrieve.elastic-storage` to the OpFab exchange `ack` is added
in RabbitMQ, like the `card` binding.

!!! warning
    Add the `ack` binding only after this retriever version is deployed. An
    older retriever stores every message as a card document with the card id
    as the document id, so ACK messages would replace the card documents.
