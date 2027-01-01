**Français** | [English](README.en.md)

# Habitat360

Lakehouse Azure Databricks qui publie, pour chaque commune d'Île-de-France, le marché immobilier (DVF) et la
performance énergétique observée (DPE), avec l'historique et la cause de chaque révision.

![Architecture](docs/architecture.png)

## Ce que fait le projet

- **Collecte automatique** de cinq sources officielles : empreintes vérifiées, originaux DVF archivés, adresses supprimées.
- **Qualité** : règles DQX par ligne avec quarantaine, puis contrôles bloquants département par département.
- **Publication atomique** : toutes les vues `gold` basculent ensemble. Un run en échec reste invisible.
- **Révisions expliquées** : `gold.mart_revision` liste les chiffres modifiés et distingue une révision de la source
  d'un changement de calcul. Un écart sans cause connue bloque la publication.
- **Trois Metric Views** et un **agent Genie** définis en code. On l'interroge en français ou en anglais,
  et une recette automatique vérifie les deux langues.
- **Retour arrière** en une commande, sans recalcul.

## Essayer en local

Python 3.12, [uv](https://docs.astral.sh/uv/) et Java 17. Aucun compte cloud n'est nécessaire.

```bash
uv sync --all-groups
uv run ruff check .
uv run pytest tests/unit tests/integration   # vraies tables Delta, données synthétiques
setup/check_bundles.sh                       # CLI Databricks 1.27 requise
```

## Organisation

| Dossier | Contenu |
|---|---|
| `src/habitat360/` | Le wheel : collecte, Silver, Gold, publication, Metric Views, recette Genie |
| `contracts/` | Contrats lus par la plateforme d'ingestion (Landing Zone et Bronze) |
| `databricks.yml`, `resources/` | Bundle des données : deux jobs |
| `consumption/` | Bundle de restitution : SQL Warehouse, agent Genie et sa recette |
| `setup/` | Azure et Unity Catalog, un environnement à la fois |
| `docs/` | [Déploiement](docs/deploiement.md), [exploitation](docs/exploitation.md), [indicateurs](docs/indicateurs.md), [décisions](docs/decisions.md), [vérifications](docs/verifications.md) |

## Limites à connaître

- Les DPE décrivent les logements diagnostiqués, pas le parc entier.
- Les ventes sont au grain de la commune (de l'arrondissement à Paris). Aucune estimation d'un bien.
- Ce dépôt ne contient aucune donnée réelle. Landing Zone et Bronze viennent d'une plateforme d'ingestion séparée.
