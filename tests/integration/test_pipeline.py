"""Silver -> Gold -> publication -> retour arrière, sur de vraies tables Delta locales.

Ce qui n'existe que sur Databricks (volumes, droits, Metric Views, Genie) est vérifié en DEV puis en UAT.
"""
from pathlib import Path
from unittest.mock import create_autospec

import pytest
import yaml
from databricks.sdk import WorkspaceClient
from factories import DPE, DVF, dpe, dvf
from pyspark.sql import functions as F

from habitat360 import cli, collectors, dqx, gold, ops, quality

C = "spark_catalog"
ARGS = ["--catalog", C, "--bronze", f"{C}.bronze", "--departements", "75,94", "--years", "2024,2025"]
TERRITORIES = [("2026", "75101", "75101", "Paris 1er", "ARM", "75", "Paris", "1", "MGP", "", ""),
               ("2026", "94028", "94028", "Créteil", "COM", "94", "Val-de-Marne", "1", "MGP", "2", "GPSEA"),
               ("2026", "94999", "94028", "Ancienne", "COMD", "94", "Val-de-Marne", "1", "MGP", "2", "GPSEA")]


def load(spark, table, rows, columns):
    schema = ", ".join(f"{c} {'timestamp' if c == '_ingested_at' else 'string'}" for c in columns)
    df = spark.createDataFrame(rows, schema).withColumn("_dq_status", F.lit("VALID"))
    for name, value in (("_source_file", F.lit("f")), ("_ingested_at", F.current_timestamp())):
        if name not in columns:
            df = df.withColumn(name, value)
    df.write.format("delta").mode("append").saveAsTable(f"{C}.bronze.{table}")


def deliver(spark, snapshot, price=300000, n=20):
    load(spark, "h360_dvf", [dvf(f"{com}-{i}", valeur=str(price), commune=com, snapshot=snapshot)
                             for com in ("75101", "94028") for i in range(n)], DVF)


def run(run_id, *commands):
    for command in commands:
        cli.main([command, *ARGS, "--run-id", run_id])


def price(spark):
    return spark.sql(f"SELECT prix_m2_median FROM {C}.gold.mart_commune_year "
                     "WHERE code_commune = '94028' AND annee = 2025").first()[0]


@pytest.fixture(scope="module")
def lake(spark):
    patch = pytest.MonkeyPatch()
    patch.setattr(dqx, "WorkspaceClient", lambda: create_autospec(WorkspaceClient))
    for schema in ("bronze", "silver", "store", "gold", "ops"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {C}.{schema}")
    ops.create_tables(spark, C)
    load(spark, "h360_territoires", TERRITORIES, collectors.TERRITORY_COLUMNS)
    load(spark, "h360_logements", [("2023", t[1], occ, "x", "Maison", "100") for t in TERRITORIES
                                   for occ in ("Résidences principales", "Logements vacants")],
         ["millesime", "code_commune", "occupation", "periode_construction", "type_logement", "logements"])
    load(spark, "h360_sdes", [("2026", "1", "t", "d", "m", "F", "12.5")],
         ["millesime", "tableau", "titre", "dimension", "modalite", "classe", "milliers_logements"])
    load(spark, "h360_dpe", [(*dpe(f"{com}-{i}", classe="G" if i < 3 else "C", commune=com),)
                             # Le 94 est livré sous le code d'une commune fusionnée.
                             for com in ("75101", "94999") for i in range(12)], [*DPE, "_ingested_at"])
    deliver(spark, "2026-04-20")
    run("r1", "silver", "gold")
    yield spark
    patch.undo()


def test_full_cycle(lake, monkeypatch):
    spark = lake
    assert price(spark) == 5000
    assert spark.table(f"{C}.gold.mart_commune_year").count() == 4          # 2 territoires x 2 années
    assert spark.table(f"{C}.gold.dim_territoire").where("nb_logements = 200 AND nb_logements_vacants = 100").count() == 2

    # Relance sur les mêmes livraisons : mêmes lignes, aucun écart.
    run("r2", "silver", "gold")
    assert spark.table(f"{C}.gold.fact_transactions").count() == 40
    assert spark.table(f"{C}.silver.transactions").count() == 40
    assert spark.table(f"{C}.gold.mart_revision").count() == 0

    # Nouvelle livraison : l'écart est publié avec sa cause.
    deliver(spark, "2026-10-20", price=330000)
    run("r3", "silver", "gold")
    assert price(spark) == 5500
    found = spark.table(f"{C}.gold.mart_revision").collect()
    assert {(r.indicateur, r.valeur_avant, r.valeur_apres, r.cause, r.publication_precedente) for r in found} == {
        ("prix_m2_median", 5000.0, 5500.0, "REVISION_SOURCE", "r2")}

    # Livraison amputée : refusée, les vues ne bougent pas.
    deliver(spark, "2026-11-01", n=10)
    with pytest.raises(quality.QualityError, match="volume_75_2025 : 10, attendu >= 18"):
        run("r4", "silver")
    assert ops.approved(spark, C, "dvf") == "2026-10-20" and price(spark) == 5500

    # Panne au milieu de Gold : des tables sont déjà écrites, mais rien n'est visible.
    with monkeypatch.context() as patch:
        patch.setattr(gold, "revisions", lambda *_: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            run("r5", "gold")
    assert spark.table(f"{C}.store.mart_commune_year").where("release_id = 'r5'").count() == 4
    assert spark.table(f"{C}.gold.mart_commune_year").count() == 4

    # Retour arrière : la livraison écartée n'est pas republiée au run suivant.
    cli.main(["rollback", "--catalog", C, "--release-id", "r1", "--reason", "essai"])
    assert price(spark) == 5000
    assert ops.rejected(spark, C, "dvf") == ["2026-10-20"]
    with pytest.raises(quality.QualityError):   # 2026-11-01 reste la plus récente, et reste amputée
        run("r6", "silver")
    with pytest.raises(ValueError, match="introuvable"):
        cli.main(["rollback", "--catalog", C, "--release-id", "inconnue"])


def test_an_unexplained_difference_blocks_the_publication(lake, monkeypatch):
    original = gold.mart_commune_year
    monkeypatch.setattr(gold, "mart_commune_year", lambda *args: original(*args).withColumn(
        "prix_m2_median", F.col("prix_m2_median") + 1))
    with pytest.raises(quality.QualityError, match="ecarts_inexpliques"):
        run("r9", "gold")


def measures(spark, view: dict, where: str, *group: str) -> list:
    """Exécute les expressions d'une Metric View sur Spark, sans la syntaxe propre à Databricks."""
    joins = " ".join(f"LEFT JOIN {j['source']} AS {j['name']} ON {j['on']}" for j in view.get("joins", []))
    dims = ", ".join(f"{d['expr']} AS {d['name']}" for d in view["dimensions"])
    inner = [d["expr"] for d in view["dimensions"] if d["name"] in group]
    assert spark.sql(f"SELECT {dims} FROM {view['source']} AS source {joins}").columns  # dimensions valides
    exprs = ", ".join(f"{m['expr']} AS {m['name']}" for m in view["measures"])
    return spark.sql(f"SELECT {exprs} FROM {view['source']} AS source {joins} WHERE {where} "
                     + (f"GROUP BY {', '.join(inner)}" if inner else "")).collect()


def test_metric_views_compute_and_mask(lake):
    views = {}
    for statement in cli.metric_views(C):
        name = statement.split(" WITH METRICS")[0].rsplit(".", 1)[1]
        views[name] = yaml.safe_load(statement.split("$$")[1])
    assert list(views) == ["mv_real_estate", "mv_energy_performance", "mv_territory_intelligence"]
    (sales,) = measures(lake, views["mv_real_estate"], "dim_territoire.nom_departement = 'Paris'")
    assert sales.nb_ventes_eligibles == 20 and float(sales.prix_m2_median) == float(sales.prix_m2_pondere)
    (energy,) = measures(lake, views["mv_energy_performance"], "source.code_commune = '94028'")
    assert (energy.nb_dpe_valides, energy.nb_dpe_fg, float(energy.part_fg_observee)) == (12, 3, 0.25)
    (small,) = measures(lake, views["mv_energy_performance"], "source.classe_observee = 'G' AND dim_territoire.code_departement = '94'")
    assert small.nb_dpe_valides == 3 and small.nb_dpe_fg is None and small.part_fg_observee is None
    (area,) = measures(lake, views["mv_territory_intelligence"], "source.nom_epci = 'MGP'")
    assert area.parc_logements == 400 and area.dpe_pour_100_logements == 100 * 24 / 800
    assert float(area.prix_m2_territoire) == float(measures(lake, views["mv_real_estate"], "true")[0].prix_m2_pondere)


def test_document_search_ranks_the_relevant_page_first(spark):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {C}.knowledge")
    rows = [("a.pdf", 1, "Dispositions légales sur les données. " * 30, "u"),
            ("b.pdf", 7, "Lexique. Une disposition est une mutation distincte dans un même acte.", "u")]
    spark.createDataFrame(rows, cli.DOCUMENT_PAGES).write.format("delta").saveAsTable(f"{C}.knowledge.document_pages")
    sql = Path(cli.__file__).parent / "sql/search_documents.sql"
    spark.sql(sql.read_text(encoding="utf-8").replace("{catalog}", C))
    spark.sql(f"USE {C}.knowledge")  # Spark local refuse le nom complet d'une fonction table
    try:
        found = spark.sql("SELECT * FROM search_documents('disposition mutation acte')").collect()
        assert (found[0].document, found[0].page) == ("b.pdf", 7) and len(found) <= 5
        assert spark.sql("SELECT * FROM search_documents('introuvable')").count() == 0
    finally:
        spark.sql(f"USE {C}.default")
