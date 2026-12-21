# opcoord-tool
Regional coordination tool for operational data based on OperatorFabric open source application

Three workers turn CSA security analysis results (SAR) and remedial action
schedules (RAS) into OpFab cards, store the cards in Elasticsearch, and load
the CSA input lists into OpFab once a day.

<a href="./docs/opfab-architecture.drawio.svg" target="_blank" rel="noopener noreferrer">
  <img src="./docs/opfab-architecture.drawio.svg" alt="Architecture diagram">
</a>

Details: [docs/architecture.md](docs/architecture.md).

## Documentation

Architecture, worker behaviour, configuration and the API reference live in
[`docs/`](docs/index.md). Preview the site locally with
`uv run --group docs mkdocs serve`.
