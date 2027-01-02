"""Point d'entrée unique du wheel : h360 <commande> --catalog ... (une commande = une tâche du job)."""
from __future__ import annotations

import argparse
import json
import os
from datetime import date
from importlib.resources import files
from pathlib import Path

from habitat360 import collectors, config, ops, quality

STORE = ("dim_territoire", "dim_dpe_methodology", "fact_transactions", "fact_dpe", "fact_energy_estimates",
         "mart_commune_year", "mart_revision")
DOCUMENT_PAGES = "document string, page int, texte string, url string"


def _spark():
    from pyspark.sql import SparkSession

    return SparkSession.builder.getOrCreate()


def _gate(spark, a, dataset: str, snapshot: str | None, checks: list[quality.Check]) -> None:
    """Enregistre tous les contrôles, réussis ou non, puis bloque la suite si besoin."""
    ops.record_checks(spark, a, dataset, snapshot, checks)
    for check in checks:
        print(dataset, snapshot, check)
    quality.enforce(checks)


def _out(a) -> Path:
    return Path(a.out)


def _archive(a) -> Path:
    return Path(a.archive or f"/Volumes/{a.catalog}/ops/archive")


# --- Préparation et collecte ------------------------------------------------------------------------------

def setup(a) -> None:
    spark = _spark()
    for schema in ("silver", "store", "gold", "knowledge", "ops"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {a.catalog}.{schema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {a.catalog}.ops.archive")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {a.catalog}.knowledge.documents")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {a.catalog}.knowledge.document_pages ({DOCUMENT_PAGES}) USING DELTA")
    spark.sql((files("habitat360") / "sql/search_documents.sql").read_text(encoding="utf-8").replace("{catalog}", a.catalog))
    ops.create_tables(spark, a.catalog)


def preflight(a) -> None:
    """Prépare les objets, trace le démarrage, puis vérifie ce qui ferait échouer la suite."""
    setup(a)
    spark = _spark()
    ops.record_run(spark, a, "RUNNING", {})
    _out(a).mkdir(parents=True, exist_ok=True)
    _gate(spark, a, "preflight", None, ops.probe(
        spark, a.bronze, _out(a), os.environ.get("DATABRICKS_RUNTIME_VERSION")))


def collect_dvf(a) -> None:
    collectors.collect_dvf(_out(a), _archive(a), a.years, a.departements)


def collect_dpe(a) -> None:
    collectors.collect_dpe(_out(a), a.years, a.departements, a.date)


def collect_reference(a) -> None:
    collectors.collect_reference(_out(a), _archive(a))


def collect_documents(a) -> None:
    setup(a)  # ce job peut passer avant le premier run de habitat360
    spark, folder = _spark(), Path(f"/Volumes/{a.catalog}/knowledge/documents")
    collectors.collect_documents(folder, _archive(a))
    rows = collectors.document_pages(folder)
    spark.createDataFrame(rows, DOCUMENT_PAGES).write.format("delta").mode("overwrite").saveAsTable(
        f"{a.catalog}.knowledge.document_pages")
    print(f"{len(rows)} pages de documents lisibles par l'agent")


def manifest(a) -> None:
    """Charge dans ops.file_manifest les fichiers collectés qui n'y sont pas encore."""
    records = [json.loads(f.read_text(encoding="utf-8")) for f in sorted((_out(a) / "_manifests").glob("*.json"))]
    print(ops.record_files(_spark(), a, records), "fichiers ajoutés au manifeste")


# --- Silver -----------------------------------------------------------------------------------------------

def _territoires(spark, a):
    from pyspark.sql import functions as F

    from habitat360 import gold, silver

    df = spark.table(f"{a.bronze}.h360_territoires").where("_dq_status = 'VALID'")
    return silver.latest_file(gold.latest(df), "millesime").where(
        F.col("code_departement").isin(a.departements)).select(*collectors.TERRITORY_COLUMNS)


def silver(a) -> None:
    from pyspark.sql import functions as F

    from habitat360 import dqx, methodology
    from habitat360 import silver as rules

    spark = _spark()
    territoires = _territoires(spark, a).localCheckpoint()
    mergers = territoires.where("code_commune <> code_actuel")
    ref = territoires.where("code_commune = code_actuel").select("code_commune", "code_departement")
    communes = dict.fromkeys(a.departements, 0) | {
        r[0]: r[1] for r in ref.groupBy("code_departement").count().collect()}
    if missing := [dep for dep, n in communes.items() if not n]:
        raise quality.QualityError(f"aucun territoire pour {missing}")

    def write(df, table: str, snapshot: str) -> None:
        name = f"{a.catalog}.silver.{table}"
        writer = df.write.format("delta").mode("overwrite").option("mergeSchema", "true")
        if spark.catalog.tableExists(name):
            writer = writer.option("replaceWhere", f"snapshot_id = '{date.fromisoformat(snapshot)}'")
        writer.saveAsTable(name)

    def process(dataset: str, bronze: str, table: str, file_keys: dict, build, check) -> None:
        df = spark.table(f"{a.bronze}.{bronze}").where("_dq_status = 'VALID'")
        blocked = ops.rejected(spark, a.catalog, dataset)
        snapshot = df.where(~F.col("snapshot_id").isin(blocked)).agg(F.max("snapshot_id")).first()[0]
        if snapshot is None:
            raise quality.QualityError(f"{bronze} : aucune livraison exploitable")
        previous = ops.approved(spark, a.catalog, dataset)
        df = df.where(F.col("snapshot_id") == snapshot).withColumns(file_keys)
        df = rules.latest_file(df, *file_keys).drop(*file_keys)
        accepted, quarantined, checks = dqx.apply(build(df), table, ref.select("code_commune"), a.run_id)
        # La quarantaine est écrite avant le verdict, pour rester consultable après un refus.
        write(quarantined, f"{table}_quarantine", snapshot)
        active = (spark.table(f"{a.catalog}.silver.{table}").where(F.col("snapshot_id") == previous)
                  if previous else None)
        _gate(spark, a, dataset, snapshot, checks + check(accepted, active, communes, a.years))
        write(accepted, table, snapshot)
        ops.decide(spark, a, dataset, snapshot, "APPROVED")

    scope = [F.year("date_mutation").isin(a.years), F.col("code_departement").isin(a.departements)]
    process("dvf", "h360_dvf", "transactions",
            {"_annee": F.substring("date_mutation", 1, 4), "_dep": F.col("code_departement")},
            lambda df: rules.transactions(rules.current_commune(
                df.where(scope[0] & scope[1]), "code_commune", mergers)), quality.check_transactions)
    methods = spark.createDataFrame(methodology.ROWS, methodology.SCHEMA)
    process("dpe", "h360_dpe", "diagnostics", {"_dep": F.col("code_departement_ban")},
            lambda df: rules.diagnostics(rules.current_commune(
                df.where(F.col("code_departement_ban").isin(a.departements)), "code_insee_ban", mergers), methods),
            quality.check_diagnostics)


# --- Gold -------------------------------------------------------------------------------------------------

def gold(a) -> None:
    """Écrit une publication complète à l'écart, la contrôle, puis la rend visible en un seul ajout."""
    from pyspark.sql import functions as F

    from habitat360 import gold as build
    from habitat360 import methodology
    from habitat360 import silver as rules

    spark = _spark()
    release = {"release_id": a.run_id, "dvf_snapshot": ops.approved(spark, a.catalog, "dvf"),
               "dpe_snapshot": ops.approved(spark, a.catalog, "dpe"), "rules_version": config.rules_version(),
               "git_commit": a.git_commit}
    sources = [collectors.sources()[k]["millesime"] for k in ("territoires", "logements", "sdes")]
    release["scope"] = f"{','.join(a.departements)}|{','.join(map(str, a.years))}|{','.join(sources)}"
    history = ops.releases(spark, a.catalog)
    previous = next((r for r in history if r["release_id"] != a.run_id), None)

    def save(df, table: str):
        name = f"{a.catalog}.store.{table}"
        writer = (df.withColumn("release_id", F.lit(a.run_id)).write.format("delta").mode("overwrite")
                  .partitionBy("release_id").option("mergeSchema", "true"))
        if spark.catalog.tableExists(name):
            writer = writer.option("replaceWhere", f"release_id = '{a.run_id}'")
        writer.saveAsTable(name)
        return spark.table(name).where(F.col("release_id") == a.run_id).drop("release_id")

    def bronze(table: str):
        df = build.latest(spark.table(f"{a.bronze}.{table}").where("_dq_status = 'VALID'"))
        return rules.latest_file(df, "millesime")

    tx = spark.table(f"{a.catalog}.silver.transactions").where(F.col("snapshot_id") == release["dvf_snapshot"])
    dpe = spark.table(f"{a.catalog}.silver.diagnostics").where(F.col("snapshot_id") == release["dpe_snapshot"])
    territoires = save(_territoires(spark, a).where("code_commune = code_actuel").drop(
        "millesime", "code_actuel").join(
        build.housing(bronze("h360_logements")), "code_commune", "left"), "dim_territoire")
    save(spark.createDataFrame(methodology.ROWS, methodology.SCHEMA), "dim_dpe_methodology")
    tx = save(tx, "fact_transactions")
    dpe = save(dpe.where("valide").drop("diagnostic_id"), "fact_dpe")
    save(bronze("h360_sdes").select(
        "millesime", "tableau", "titre", "dimension", "modalite", "classe",
        F.expr("try_cast(milliers_logements AS double)").alias("milliers_logements")).distinct(),
        "fact_energy_estimates")
    mart = save(build.mart_commune_year(tx, dpe, territoires, a.years), "mart_commune_year")
    old = (spark.table(f"{a.catalog}.store.mart_commune_year")
           .where(F.col("release_id") == previous["release_id"]) if previous else None)
    causes = {d: build.cause(previous, release, d) for d in ("dvf", "dpe")}
    changes = save(build.revisions(mart, old, causes).withColumn(
        "publication_precedente", F.lit(previous["release_id"] if previous else None).cast("string")),
        "mart_revision")

    total = mart.agg(F.sum("nb_mutations"), F.sum("nb_dpe_valides"), F.count_if(F.col("nb_logements").isNull())).first()
    expected = (tx.count(), dpe.count(), territoires.count() * len(a.years))
    unexplained = changes.where("cause = 'INEXPLIQUE'").count()
    _gate(spark, a, "gold", None, [
        quality.Check("ventes_reconciliees", total[0] == expected[0], str(total[0]), str(expected[0])),
        quality.Check("dpe_reconcilies", total[1] == expected[1], str(total[1]), str(expected[1])),
        quality.Check("grain_mart", mart.count() == expected[2], str(mart.count()), str(expected[2])),
        quality.Check("parc_insee_complet", total[2] == 0, str(total[2]), "0"),
        quality.Check("ecarts_inexpliques", unexplained == 0, str(unexplained), "0"),
    ])
    for table in STORE:
        ops.create_view(spark, a.catalog, table)
    ops.publish(spark, a, release)
    _prune(spark, a)


def _prune(spark, a) -> None:
    """Garde les dernières publications. Les livraisons DVF restent toutes : la source les supprime."""
    history = ops.releases(spark, a.catalog)
    kept = list({r["release_id"]: r for r in history}.values())[:config.RELEASES_CONSERVEES]
    ids = ", ".join(f"'{r['release_id']}'" for r in kept)
    for table in STORE:
        spark.sql(f"DELETE FROM {a.catalog}.store.{table} WHERE release_id NOT IN ({ids})")
    snapshots = ", ".join(sorted({f"'{r['dpe_snapshot']}'" for r in kept}))
    for table in ("diagnostics", "diagnostics_quarantine"):
        spark.sql(f"DELETE FROM {a.catalog}.silver.{table} WHERE snapshot_id NOT IN ({snapshots})")


def rollback(a) -> None:
    """Réaffiche une publication conservée et écarte les livraisons de la publication abandonnée."""
    spark = _spark()
    history = ops.releases(spark, a.catalog)
    stored = {r[0] for r in spark.table(f"{a.catalog}.store.mart_commune_year").select("release_id").distinct().collect()}
    target = next((r for r in history if r["release_id"] == a.release_id and a.release_id in stored), None)
    if target is None:
        raise ValueError(f"publication {a.release_id} introuvable ; disponibles : {sorted(stored)}")
    for dataset in ("dvf", "dpe"):
        bad, good = history[0][f"{dataset}_snapshot"], target[f"{dataset}_snapshot"]
        if bad != good:
            ops.decide(spark, a, dataset, bad, "REJECTED", a.reason)
            ops.decide(spark, a, dataset, good, "APPROVED", a.reason)
    ops.publish(spark, a, target, a.reason)


def semantic(a) -> None:
    """Metric Views, puis droits des analystes."""
    spark = _spark()
    for statement in metric_views(a.catalog):
        spark.sql(statement)
    if a.readers:
        _gate(spark, a, "acces", None, ops.grant_readers(spark, a.catalog, a.readers))


def metric_views(catalog: str) -> list[str]:
    text = files("habitat360").joinpath("sql", "metric_views.sql").read_text(encoding="utf-8")
    return text.replace("{catalog}", catalog).replace("{seuil}", str(config.SEUIL_EFFECTIF)).split("\n-- @@\n")


# --- Fin de run et recette ---------------------------------------------------------------------------------

def finalize(a) -> None:
    """Dernière tâche, lancée même après un échec. Elle échoue à son tour si une tâche a échoué :
    sinon Databricks marquerait le run comme réussi."""
    states = dict(pair.split("=", 1) for pair in a.states.split(","))
    failed = {task: state for task, state in states.items() if state != "success"}
    ops.record_run(_spark(), a, "FAILED" if failed else "SUCCESS", states)
    if failed:
        raise RuntimeError(f"run incomplet : {failed}")


def genie_eval(a) -> None:
    from habitat360 import genie

    genie.evaluate(a.catalog, a.space_id, a.warehouse_id, Path(a.benchmark))


COMMANDS = {"setup": setup, "preflight": preflight, "collect-dvf": collect_dvf, "collect-dpe": collect_dpe,
            "collect-reference": collect_reference, "collect-documents": collect_documents, "manifest": manifest,
            "silver": silver, "gold": gold, "semantic": semantic, "rollback": rollback, "finalize": finalize,
            "genie-eval": genie_eval}


def _departements(value: str) -> list[str]:
    deps = list(config.DEPARTEMENTS) if value == "idf" else sorted(set(value.split(",")))
    if unknown := [d for d in deps if d not in config.DEPARTEMENTS]:
        raise argparse.ArgumentTypeError(f"départements hors Île-de-France : {unknown}")
    return deps


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="h360")
    p.add_argument("command", choices=list(COMMANDS))
    p.add_argument("--catalog", default="habitat_dev")
    p.add_argument("--bronze", default="main_dev.bronze")
    p.add_argument("--out", default="/Volumes/main_dev/landing/input/_source/habitat360")
    p.add_argument("--archive", help="défaut : volume ops.archive du catalogue")
    p.add_argument("--departements", type=_departements, default="94", help="« 94 », « 75,94 » ou « idf »")
    p.add_argument("--years", type=lambda v: sorted({int(y) for y in v.split(",")}), default="2024,2025")
    p.add_argument("--date", type=lambda v: date.fromisoformat(v).isoformat(), default=date.today().isoformat(),
                   help="date du run : identique pour toutes les relances, elle identifie la livraison DPE")
    p.add_argument("--run-id", default="local")
    p.add_argument("--git-commit", default="local")
    p.add_argument("--reason", default="")
    p.add_argument("--benchmark", default="consumption/benchmark.yml")
    for name in ("--readers", "--states", "--release-id", "--space-id", "--warehouse-id"):
        p.add_argument(name)
    a = p.parse_args(argv)
    COMMANDS[a.command](a)


if __name__ == "__main__":
    main()
