# RAS process

Remedial Action Schedule (RAS): a remedial action proposed by the RCC to a TSO.
The TSO accepts or rejects it in OpFab.

## Overview

```mermaid
flowchart LR
    CSA[CSA process] -- "RAS NC message" --> RMQ[(RabbitMQ)]
    RMQ --> PUB[Card publicator]
    SAR[SAR cards] -. "linked violations" .-> PUB
    PUB --> CARD[OpFab card<br/>ra_coordination / proposed]
    RCC[RCC operator] -- "user card" --> MAN[OpFab card<br/>ra_coordination / manualProposed]
    CARD --> TSO[TSO operator]
    MAN --> TSO
    TSO -- "accept / reject" --> RESP[Response card<br/>submitted]
```

## Steps

1. **Input.** CSA publishes a RAS NC message. Alternatively, an RCC operator
   creates a manual proposal through the OpFab user card.
2. **Conversion.** The card publicator converts the XML into card data.
3. **Enrichment.** Reference data and linked SAR violations are added.
4. **Publication.** The card is sent to the RCC and the target TSO.
5. **Response.** The TSO accepts or rejects the proposal (with a reason).
6. **Storage.** The card retriever stores the cards in Elasticsearch.

## OpFab cards

| | Automatic | Manual |
|---|---|---|
| Process / state | `ra_coordination` / `proposed` | `ra_coordination` / `manualProposed` |
| Created by | Card publicator | RCC operator (user card) |
| Recipients | Publisher entity and target TSO | Target TSO |
| Response state | `submitted` | `submitted` |
| Acknowledgement | Not allowed (`acknowledgmentAllowed: "Never"`). The decision is a response card, not an acknowledgement | same |
| Bundle | `opcoordplatform`: `process_bundles/coordination` | same |

## Storage

The card retriever stores each decision as its own document: id `ra_coordination.<proposal processInstanceId>_<TSO
entity>`, state `submitted`, `card.parentCardId` = the proposal's card id. "Submit decision" adds it, "Modify
decision" sends nothing, and submitting again overwrites it (`UPDATE`). The proposal document does not change.

Set `RETRIEVER_ACK_PROCESSES='["crosa"]'`, so RAS proposals get no acknowledgement status (`acks`): they cannot
be acknowledged, so they would always look not acknowledged, and the auto-acknowledgement would acknowledge them.
Response cards never get one.

## Open points

- _TBD_
