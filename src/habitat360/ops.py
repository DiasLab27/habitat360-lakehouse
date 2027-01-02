"""Exploitation : tables en ajout seul, approbation des livraisons, publication atomique, contrôles de démarrage."""
from __future__ import annotations

from pathlib import Path

from pyspark.errors import PySparkException
from pyspark.sql import functions as F

from habitat360.quality import Check

TABLES = {
    "pipeline_runs": "run_id string, git_commit string, status string, details string, recorded_at timestamp",
    "file_manifest": ("source_id string, release_id string, period string, file_name string, sha256 string, "
                      "size_bytes bigint, rows bigint, url string, source_checksum string, license string, "
                      "fetched_at string, run_id string, recorded_at timestamp"),
    "quality_results": ("run_id string, dataset string, snapshot_id string, check_name string, passed boolean, "
                        "value string, expected string, blocking boolean, recorded_at timestamp"),
    # Une livraison est APPROVED ou REJECTED ; sa dernière ligne fait foi.
    "approvals": ("dataset string, snapshot_id string, status string, reason string, run_id string, "
                  "git_commit string, recorded_at timestamp"),
    # La dernière ligne désigne la publication visible dans gold.
    "releases": ("release_id string, dvf_snapshot string, dpe_snapshot string, rules_version string, "
                 "scope string, git_commit string, reason string, recorded_at timestamp"),
}
MIN_RUNTIME = (17, 3)  # synonymes des Metric Views


def create_tables(spark, catalog: str) -> None:
    for name, columns in TABLES.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.ops.{name} ({columns}) USING DELTA")


def append(spark, catalog: str, table: str, rows: list[tuple]) -> None:
    schema = TABLES[table].rsplit(",", 1)[0]  # recorded_at est ajouté ici
    (spark.createDataFrame(rows, schema).withColumn("recorded_at", F.current_timestamp())
     .write.format("delta").mode("append").saveAsTable(f"{catalog}.ops.{table}"))


def record_run(spark, a, status: str, states: dict[str, str]) -> None:
    details = ", ".join(f"{task}={state}" for task, state in states.items())
    append(spark, a.catalog, "pipeline_runs", [(a.run_id, a.git_commit, status, details)])


def record_checks(spark, a, dataset: str, snapshot: str | None, checks: list[Check]) -> None:
    append(spark, a.catalog, "quality_results",
           [(a.run_id, dataset, snapshot, c.name, c.passed, c.value, c.expected, c.blocking) for c in checks])


def record_files(spark, a, records: list[dict]) -> int:
    known = {(r.file_name, r.sha256) for r in
             spark.table(f"{a.catalog}.ops.file_manifest").select("file_name", "sha256").collect()}
    fields = [c.split()[0] for c in TABLES["file_manifest"].split(", ")][:-2]
    rows = [(*(r[f] for f in fields), a.run_id) for r in records if (r["file_name"], r["sha256"]) not in known]
    if rows:
        append(spark, a.catalog, "file_manifest", rows)
    return len(rows)


# --- Livraisons -----------------------------------------------------------------------------------------

def _decisions(spark, catalog: str, dataset: str) -> dict[str, tuple]:
    """snapshot_id -> (date, statut) de la dernière décision."""
    rows = (spark.table(f"{catalog}.ops.approvals").where(F.col("dataset") == dataset).groupBy("snapshot_id")
            .agg(F.max(F.struct("recorded_at", "status")).alias("last")).collect())
    return {r.snapshot_id: (r["last"].recorded_at, r["last"].status) for r in rows}


def approved(spark, catalog: str, dataset: str) -> str | None:
    """Livraison approuvée le plus récemment : la seule que Gold utilise."""
    valid = [(when, snap) for snap, (when, status) in _decisions(spark, catalog, dataset).items()
             if status == "APPROVED"]
    return max(valid)[1] if valid else None


def rejected(spark, catalog: str, dataset: str) -> list[str]:
    return [s for s, (_, status) in _decisions(spark, catalog, dataset).items() if status == "REJECTED"]


def decide(spark, a, dataset: str, snapshot: str, status: str, reason: str = "") -> None:
    append(spark, a.catalog, "approvals", [(dataset, snapshot, status, reason, a.run_id, a.git_commit)])


# --- Publications ---------------------------------------------------------------------------------------

def releases(spark, catalog: str) -> list[dict]:
    """De la plus récente à la plus ancienne ; la première est visible."""
    rows = spark.table(f"{catalog}.ops.releases").orderBy(F.col("recorded_at").desc()).collect()
    return [r.asDict() for r in rows]


def publish(spark, a, release: dict, reason: str = "") -> None:
    """Un seul ajout Delta : toutes les vues gold basculent ensemble, ou aucune."""
    fields = [c.split()[0] for c in TABLES["releases"].split(", ")][:-2]
    append(spark, a.catalog, "releases", [(*(release[f] for f in fields), reason)])


def create_view(spark, catalog: str, table: str) -> None:
    columns = ", ".join(c for c in spark.table(f"{catalog}.store.{table}").columns if c != "release_id")
    spark.sql(f"CREATE OR REPLACE VIEW {catalog}.gold.{table} AS SELECT {columns} FROM {catalog}.store.{table} "
              f"WHERE release_id = (SELECT max_by(release_id, recorded_at) FROM {catalog}.ops.releases)")


# --- Démarrage et accès -----------------------------------------------------------------------------------

def probe(spark, bronze: str, source: Path, runtime: str | None) -> list[Check]:
    try:
        spark.sql(f"SHOW TABLES IN {bronze}").collect()
        access = "ok"
    except PySparkException as exc:  # le motif exact doit apparaître dans quality_results
        access = type(exc).__name__
    parts = (runtime or "").split(".")
    version = tuple(int(x) for x in parts[:2]) if len(parts) > 1 and all(x.isdigit() for x in parts[:2]) else None
    return [
        Check("schema_bronze_lisible", access == "ok", access, "ok"),
        Check("depot_accessible", source.is_dir(), str(source.is_dir()), "True"),
        # « 18.x » n'est pas comparable : on le note sans bloquer.
        Check("runtime", version is None or version >= MIN_RUNTIME, runtime or "inconnu", ">= 17.3",
              blocking=version is not None),
    ]


READABLE = ("mv_real_estate", "mv_energy_performance", "mv_territory_intelligence", "mart_revision")
PRIVATE = ("silver", "store", "ops")


def grant_readers(spark, catalog: str, group: str) -> list[Check]:
    """Les analystes lisent les Metric Views et le journal des révisions, jamais les lignes de détail."""
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {catalog}.gold TO `{group}`")
    for name in READABLE:
        spark.sql(f"GRANT SELECT ON TABLE {catalog}.gold.{name} TO `{group}`")
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {catalog}.knowledge TO `{group}`")
    spark.sql(f"GRANT READ VOLUME ON VOLUME {catalog}.knowledge.documents TO `{group}`")
    spark.sql(f"GRANT EXECUTE ON FUNCTION {catalog}.knowledge.search_documents TO `{group}`")
    checks = []
    for schema in PRIVATE:
        rights = {r[1].replace("_", " ") for r in spark.sql(f"SHOW GRANTS `{group}` ON SCHEMA {catalog}.{schema}").collect()}
        extra = sorted(rights - {"USE CATALOG", "BROWSE"})
        checks.append(Check(f"acces_interdit_{schema}", not extra, ", ".join(extra) or "aucun", "aucun"))
    return checks
