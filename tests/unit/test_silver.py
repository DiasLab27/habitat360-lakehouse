"""Données synthétiques : aucun extrait réel dans Git."""
from unittest.mock import create_autospec

import pytest
from databricks.sdk import WorkspaceClient
from factories import DPE, DVF, dpe, dvf
from pyspark.sql import functions as F

from habitat360 import dqx, methodology, quality, silver


def run(spark, *rows):
    schema = ", ".join(f"{c} {'timestamp' if c == '_ingested_at' else 'string'}" for c in DVF)
    return {(r.snapshot_id, r.id_mutation): r
            for r in silver.transactions(spark.createDataFrame(list(rows), schema)).collect()}


def test_annexes_do_not_multiply_price(spark):
    rows = [dvf(), dvf(type_local="Dépendance", surface=None, lot="2"),
            dvf(type_local="Dépendance", surface=None, lot="3")]
    result = run(spark, *rows)[("2026-10-20", "M1")]
    assert result.eligible and result.prix_m2 == 5000


def test_same_dwelling_repeated_per_land_use_counts_once(spark):
    assert run(spark, dvf(), dvf(culture="jardins"))[("2026-10-20", "M1")].nb_logements == 1


@pytest.mark.parametrize(("rows", "motif"), [
    ([dvf(), dvf(lot="9", surface="40")], "PLUSIEURS_LOGEMENTS"),
    ([dvf(), dvf()], "LOGEMENT_AMBIGU"),
    ([dvf(), dvf(valeur="1")], "VALEURS_INCOMPATIBLES"),
    ([dvf(valeur=None)], "VALEUR_ABSENTE"),
    ([dvf(surface="0")], "SURFACE_ABSENTE"),
    ([dvf(valeur="1")], "PRIX_ATYPIQUE"),
    ([dvf(type_local="Dépendance")], "SANS_LOGEMENT"),
    ([dvf(nature="Vente en l'état futur d'achèvement")], "NATURE_HORS_PERIMETRE"),
    ([dvf(), dvf(disposition="000002")], "MUTATION_COMPLEXE"),
    ([dvf(), dvf(type_local="Local industriel. commercial ou assimilé", lot="4")], "LOCAL_ACTIVITE"),
])
def test_ineligible_reason(spark, rows, motif):
    result = run(spark, *rows)[("2026-10-20", "M1")]
    assert (result.motif_ineligibilite, result.eligible) == (motif, False)


def test_price_bounds_depend_on_the_department(spark):
    found = run(spark, dvf("PARIS", valeur="1800000", commune="75107"), dvf("CRETEIL", valeur="1800000"),
                dvf("MEAUX", valeur="48000", commune="77284"), dvf("PARIS2", valeur="48000", commune="75107"))
    assert {k[1]: r.eligible for k, r in found.items()} == {
        "PARIS": True, "CRETEIL": False, "MEAUX": True, "PARIS2": False}


def test_mutation_ids_never_cross_snapshots(spark):
    assert len(run(spark, dvf(snapshot="2026-04-01"), dvf())) == 2


def test_latest_file_ignores_earlier_load(spark):
    schema = ", ".join(f"{c} {'timestamp' if c == '_ingested_at' else 'string'}" for c in DVF)
    df = spark.createDataFrame([dvf(fichier="a"), dvf(fichier="b")], schema)
    assert [r._source_file for r in silver.latest_file(df, "snapshot_id").collect()] == ["b"]


def diagnostics(spark, *rows):
    schema = ", ".join(f"{c} string" for c in DPE) + ", _ingested_at timestamp"
    return silver.diagnostics(spark.createDataFrame(list(rows), schema),
                              spark.createDataFrame(methodology.ROWS, methodology.SCHEMA))


def test_dpe_methodology_boundaries_and_exclusions(spark):
    got = {r.diagnostic_id: r for r in diagnostics(
        spark, dpe("A", "2024-06-30"), dpe("B", "2024-07-01"), dpe("C", "2026-01-01"), dpe("D", "2027-01-01"),
        dpe("E", "2020-01-01"), dpe("F", remplace="A"), dpe("G", methode="dpe immeuble collectif"),
        dpe("H", commune="75056")).collect()}
    assert [got[k].methodology_id for k in "ABCDE"] == [
        "DPE_2021_07", "DPE_2024_07", "DPE_2026_01", "DPE_2027_01", "UNKNOWN"]
    assert got["A"].motif_exclusion == "REMPLACE" and got["G"].motif_exclusion == "DPE_IMMEUBLE"
    assert got["H"].motif_exclusion == "ARRONDISSEMENT_ABSENT" and not got["H"].valide
    assert got["B"].classe_observee == "F" and got["B"].valide


def inspect(spark, df, table):
    communes = spark.createDataFrame([("94028",)], "code_commune string")
    accepted, quarantine, checks = dqx.apply(df, table, communes, "r1", create_autospec(WorkspaceClient))
    return accepted, quarantine.collect(), {c.name: c for c in checks if not c.passed}


def test_unknown_methodology_is_reported_without_blocking(spark):
    accepted, quarantine, failed = inspect(spark, diagnostics(spark, dpe("A", "2020-01-01")), "diagnostics")
    assert list(failed) == ["dqx_warn_methode_inconnue"]
    assert accepted.count() == 1 and not quarantine   # une alerte garde la ligne et ne la met pas en quarantaine
    quality.enforce(list(failed.values()))


def test_out_of_scope_sale_is_not_a_quality_error(spark):
    schema = ", ".join(f"{c} {'timestamp' if c == '_ingested_at' else 'string'}" for c in DVF)
    tx = silver.transactions(spark.createDataFrame([dvf(valeur=None), dvf("M2", type_local="Dépendance")], schema))
    accepted, quarantine, failed = inspect(spark, tx, "transactions")
    assert (accepted.count(), quarantine, failed) == (2, [], {})
    assert accepted.columns == tx.columns


def test_bad_rows_are_quarantined_with_their_reasons(spark):
    schema = ", ".join(f"{c} {'timestamp' if c == '_ingested_at' else 'string'}" for c in DVF)
    good = silver.transactions(spark.createDataFrame([dvf(f"M{i}") for i in range(3)], schema))
    bad = (good.where("id_mutation = 'M0'").withColumn("id_mutation", F.lit("X"))
           .withColumn("date_mutation", F.lit(None).cast("date")).withColumn("code_commune", F.lit("75101")))
    accepted, quarantine, failed = inspect(spark, good.union(bad), "transactions")
    assert accepted.count() == 3
    assert [(r.id_mutation, sorted(r.regles), r.run_id) for r in quarantine] == [
        ("X", ["commune_inconnue", "date_absente"], "r1")]
    with pytest.raises(quality.QualityError, match="dqx_taux_quarantaine : 0.2500"):
        quality.enforce(list(failed.values()))


def test_duplicates_are_all_quarantined(spark):
    d = diagnostics(spark, dpe("A"), dpe("B"))
    accepted, quarantine, _ = inspect(spark, d.union(d.where("diagnostic_id = 'A'")), "diagnostics")
    assert [r.diagnostic_id for r in accepted.collect()] == ["B"] and len(quarantine) == 2
