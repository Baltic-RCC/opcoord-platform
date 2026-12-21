# RAS process

Remedial Action Schedule (RAS): a remedial action proposed by the RCC to a TSO.
The TSO accepts or rejects it in OpFab.

## Overview

```mermaid
flowchart LR
    CSA[CSA process] -- "RAS NC message" --> RMQ[(RabbitMQ)]
    RMQ --> PUB[Card publicator]
    BR[(Branch results)] -. "loading violations" .-> PUB
    PUB --> CARD[OpFab card<br/>ra_coordination / proposed]
    RCC[RCC operator] -- "user card" --> MAN[OpFab card<br/>ra_coordination / manualProposed]
    CARD --> TSO[TSO operator]
    SAR[SAR cards] -. "linked violations" .-> MAN
    MAN --> TSO
    TSO -- "accept / reject" --> RESP[Response card<br/>submitted]
```

## Steps

1. **Input.** CSA publishes a RAS NC message. Alternatively, an RCC operator
   creates a manual proposal through the OpFab user card.
2. **Conversion.** The card publicator converts the XML into card data.
3. **Enrichment.** Reference data is added, and the loading violations of the
   schedule's contingency are taken from the CSA branch results in
   Elasticsearch. A manual proposal instead looks up the SAR cards of its
   hours in OpFab, from the card template, as the user viewing it.
4. **Publication.** The card is sent to the RCC and the target TSO.
5. **Response.** The TSO accepts or rejects the proposal (with a reason).
6. **Storage.** The card retriever stores the cards in Elasticsearch.

## OpFab cards

| | Automatic | Manual |
|---|---|---|
| Process / state | `ra_coordination` / `proposed` | `ra_coordination` / `manualProposed` |
| Created by | Card publicator | RCC operator (user card) |
| Recipients | Publisher entity and target TSO | RCC entity and target TSO |
| Linked violations | CSA branch results, added at publication | SAR cards, looked up when the card is shown |
| Response state | `submitted` | `submitted` |
| Bundle | `opcoordplatform`: `process_bundles/coordination` | same |

## Open points

- _TBD_
