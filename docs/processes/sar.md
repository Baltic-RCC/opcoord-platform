# SAR process

Security Analysis Result (SAR): the outcome of the CSA security analysis for
one scenario hour. It is published to OpFab as an informational card.

## Overview

```mermaid
flowchart LR
    CSA[CSA process] -- "SAR NC message" --> RMQ[(RabbitMQ)]
    RMQ --> PUB[Card publicator]
    PUB --> OPFAB[OpFab card<br/>crosa / sar]
    OPFAB --> RET[Card retriever]
    RET --> ES[(Elasticsearch)]
```

## Steps

1. **Input.** CSA publishes a SAR NC message (one per scenario hour).
2. **Conversion.** The card publicator converts the XML into card data.
3. **Enrichment.** Reference data from Elasticsearch is added to the results.
4. **Feed.** The result (number of current violations, highest loading, count
   per area) goes into the summary and sets the severity; the run and business
   day go into the tags, so the feed groups the hourly cards of one run.
5. **Publication.** The card is posted to OpFab.
6. **Storage.** The card retriever stores the published card in Elasticsearch.
7. **Reuse.** Manual RAS proposals look up SAR cards in OpFab to show the
   linked violations. See [RAS process](ras.md).

## OpFab card

| | |
|---|---|
| Process / state | `crosa` / `sar` |
| Recipients | Entities: the RCC and the three Baltic TSOs, so a TSO answering a manual proposal can see the SAR cards it links to |
| Severity | `INFORMATION` with current violations, `COMPLIANT` without |
| Response | None (information only) |
| Bundle | `opcoordplatform`: `process_bundles/crosa` |

## Open points

- _TBD_
