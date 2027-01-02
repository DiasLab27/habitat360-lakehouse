[Français](README.md) | **English**

# Habitat360

An Azure Databricks lakehouse that publishes, for every municipality in Île-de-France (the Paris region), home sale
prices and observed energy performance, with the history and cause of every revision.

It relies on two French open datasets: **DVF**, the property sales recorded by the tax authority, and **DPE**, the
energy performance certificates, rated A to G, collected by ADEME, the French environment agency.

![Architecture](docs/architecture.png)

## Status

The full pipeline has run in a development environment on Azure Databricks, with real data for all eight departments (the
French equivalent of counties). Its results match those computed on a workstation. The UAT environment is
deployed from GitHub Actions and has passed its acceptance tests on one department. **Production has not been deployed yet.** See the [verification report](docs/verifications.md) (in French) for what is proven and what
is not.

## What it does

- **Automated collection** from official sources: DVF, DPE, INSEE (national statistics) and SDES (housing ministry
  statistics). DVF checksums are verified, original DVF files are archived, and addresses are removed.
- **Data quality**: row-level DQX rules with quarantine, then blocking checks for each department.
- **Atomic publication**: all `gold` views switch together. A failed run stays invisible.
- **Explained revisions**: `gold.mart_revision` lists every figure that changed and tells a source revision from a
  calculation change. A difference with no known cause blocks publication.
- **Three Metric Views** and a **Genie agent** defined as code. Questions can be asked in French or English, and an
  automated acceptance test checks each language separately.
- **Rollback** with one command, without recalculation.

## Try it locally

You need Python 3.12, [uv](https://docs.astral.sh/uv/) and Java 17. No cloud account is required.

```bash
uv sync --all-groups
uv run ruff check .
uv run pytest tests/unit tests/integration   # real Delta tables, synthetic data
setup/check_bundles.sh                       # requires Databricks CLI 1.27
```

## Repository layout

| Folder | Contents |
|---|---|
| `src/habitat360/` | The Python wheel: collection, Silver, Gold, publication, Metric Views, Genie acceptance test |
| `contracts/` | Data contracts read by the ingestion platform (Landing Zone and Bronze) |
| `databricks.yml`, `resources/` | Data bundle: two jobs |
| `consumption/` | Consumption bundle: SQL warehouse, Genie agent and its test questions |
| `setup/` | Azure and Unity Catalog setup, one environment at a time |
| `docs/` | In French: [deployment](docs/deploiement.md), [operations](docs/exploitation.md), [indicators](docs/indicateurs.md), [design decisions](docs/decisions.md), [verification report](docs/verifications.md) |

Code comments, table names and column names are also in French.

## Known limits

- Energy figures describe homes that have a certificate, not the whole housing stock.
- Sales are reported by municipality, or by arrondissement (city district) in Paris. The project never values an
  individual property.
- Prices and F/G shares based on fewer than 10 records are left empty.
- This repository contains no real data. The Landing Zone and Bronze layers come from a separate ingestion platform,
  which a full deployment requires.
