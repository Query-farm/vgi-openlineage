<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query OpenLineage Runs, Datasets and Column Lineage in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-openlineage/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-openlineage/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-openlineage/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-openlineage?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/openlineage/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-openlineage</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[OpenLineage](https://openlineage.io) is the open standard Airflow, Spark, dbt, Dagster,
Flink and others use to report what ran and what it read and wrote. This worker turns that
lineage into SQL: read the RunEvent / DatasetEvent / JobEvent JSON that the OpenLineage
`file` or `http` transport writes, with no server, or read a [Marquez](https://marquezproject.ai)
API server, and get typed runs, job inputs and outputs, schemas, column lineage and
multi-hop lineage walks.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/openlineage/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'openlineage' AS openlineage (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-openlineage@v0.2.0 vgi-openlineage-worker'
);

-- Normalize every OpenLineage eventType
SELECT t, openlineage.main.run_status(t) AS status
FROM (
  VALUES ('START'),
  ('RUNNING'),
  ('COMPLETE'),
  ('FAIL'),
  ('ABORT'),
  ('OTHER')
) v(t)
ORDER BY t;

-- Classify an Airflow provider and the Spark integration
SELECT openlineage.main.orchestrator(
  'https://github.com/apache/airflow/tree/providers-openlineage/1.14.0'
) AS a,
  openlineage.main.orchestrator(
    'https://github.com/OpenLineage/OpenLineage/tree/1.24.2/integration/spark'
  ) AS b;

-- Namespaces in the order Marquez first saw them
SELECT name, created_at
FROM openlineage.marquez.namespaces
ORDER BY created_at;
```

## Documentation

- **[Orchard: Query OpenLineage Runs, Datasets and Column Lineage](https://query.farm/products/orchard/connectors/openlineage/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/openlineage/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
