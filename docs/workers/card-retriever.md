# Card retriever

Stores OpFab cards in Elasticsearch, with the acknowledgement status of each TSO, so they can be searched and
reported on outside OpFab.

- **Entry point:** `card_retriever/worker.py`
- **Input:** RabbitMQ queue `opcoord.cards.retrieve.elastic-storage` (setting `RMQ_QUEUE_IN`),
  bound to the OpFab exchanges `card` and `ack`
- **Output:** one Elasticsearch document per card in `RETRIEVER_CARDS_INDEX`, with an `acks` status
- **Talks to:** RabbitMQ, Elasticsearch, and OpFab only when the optional auto-ack is on

## Processing

[`RootRetrievingHandler.handle`](../reference/card_retriever/handlers.md#card_retriever.handlers.RootRetrievingHandler.handle)
parses the message body as JSON.

- **Card messages** (`ADD`, `UPDATE`, `DELETE`) are indexed with the card's `cardId` as the document id. A card
  that is sent again therefore overwrites its earlier document instead of creating a duplicate. The document gets
  an `acks` status in which every TSO is not acknowledged yet.
- **Acknowledgement messages** (`ACK`, `UNACK`) come when a TSO user presses acknowledge on a card (or cancels
  it). They only update the `acks` status of that card's document. The "acknowledge all" button in the feed sends
  one message per card, so every acknowledged card is updated.

## Acknowledgement status

```json
"acks": {
  "acknowledged": ["10X1001A1001A55Y"],
  "not_acknowledged": ["10X1001A1001A39W", "10X1001A1001B54W"]
}
```

Every TSO recipient of the card (`card.entityRecipients`) is in one of the two lists. The card publisher
(Baltic RCC) is not a TSO, so it is in neither.

- Cards that are not acknowledged by everyone: `acks.not_acknowledged : *`
- Cards that one TSO has not acknowledged: `acks.not_acknowledged : "10X1001A1001A39W"`

An `UPDATE` of a card replaces its document and its status. OpFab resets acknowledgements on an update, unless the
card keeps them (`KEEP_EXISTING_ACKS_AND_READS`).

## Auto-ack of yesterday's cards (optional)

A fake acknowledgement, off by default. With `RETRIEVER_AUTO_ACK=true`, a background thread of the retriever runs
every hour:

1. It finds the cards whose `card.startDate` was yesterday (Vilnius time) and that some TSOs did not acknowledge.
2. It acknowledges each card in OpFab for those TSOs, as the OpFab user of the `OPFAB_` settings.
3. It lists those TSOs in `acks.auto_acknowledged`, so fake acks can be told apart from real ones.
   OpFab then sends the usual `ACK` message, which moves them to `acks.acknowledged`.

It needs the `OPFAB_` settings on the retriever and an OpFab user that is a member of the TSO entities (OpFab
rejects the acknowledgement otherwise).

To remove it, delete `auto_ack_loop` and `auto_ack_yesterday` in `card_retriever/handlers.py`, the `auto_ack`
setting in `card_retriever/settings.py` and its lines in `card_retriever/worker.py`.

## RabbitMQ binding

The worker does not create its queue or bindings. Like the `card` binding, the
binding of `opcoord.cards.retrieve.elastic-storage` to the OpFab exchange `ack`
is added in RabbitMQ.

!!! warning
    Add the `ack` binding only after this retriever version is deployed. An
    older retriever stores every message as a card document with the card id
    as the document id, so ACK messages would replace the card documents.
