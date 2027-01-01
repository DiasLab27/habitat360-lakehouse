"""Gold : chaque fait est agrégé séparément, puis joint au grain commune x année (pas de fan-out)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from habitat360.config import SEUIL_EFFECTIF

# Indicateurs comparés d'une publication à l'autre, et le jeu de données dont ils dépendent.
INDICATEURS = {"nb_ventes_eligibles": "dvf", "prix_m2_median": "dvf", "nb_dpe_valides": "dpe",
               "part_fg_observee": "dpe"}


def latest(df: DataFrame, key: str = "millesime") -> DataFrame:
    return df.where(F.col(key) == df.agg(F.max(key)).first()[0])


def housing(logements: DataFrame) -> DataFrame:
    """Parc INSEE par territoire, tous âges et types confondus."""
    n = F.expr("try_cast(logements AS double)")
    return logements.groupBy("code_commune").agg(
        F.round(F.sum(n), 0).alias("nb_logements"),
        F.round(F.sum(F.when(F.col("occupation") == "Résidences principales", n)), 0)
        .alias("nb_residences_principales"),
        F.round(F.sum(F.when(F.col("occupation") == "Logements vacants", n)), 0)
        .alias("nb_logements_vacants"))


def mart_commune_year(transactions: DataFrame, diagnostics: DataFrame, territoires: DataFrame,
                      years: list[int]) -> DataFrame:
    """Une ligne par territoire et par année demandée, même sans vente ni diagnostic."""
    ok = F.col("eligible")
    ventes = transactions.groupBy("code_commune", "annee").agg(
        F.count("*").alias("nb_mutations"),
        F.count_if("eligible").alias("nb_ventes_eligibles"),
        F.sum(F.when(ok, F.col("valeur_fonciere"))).alias("valeur_eligible"),
        F.sum(F.when(ok, F.col("surface"))).alias("surface_eligible"),
        F.median(F.when(ok, F.col("prix_m2"))).alias("_mediane"),
    )
    dpe = diagnostics.where("valide").groupBy("code_commune", "annee").agg(
        F.count("*").alias("nb_dpe_valides"),
        F.count_if(F.col("classe_observee").isin("F", "G")).alias("nb_dpe_fg"),
    )
    grid = territoires.crossJoin(
        territoires.sparkSession.createDataFrame([(y,) for y in years], "annee int"))
    mart = (grid.join(ventes, ["code_commune", "annee"], "left").join(dpe, ["code_commune", "annee"], "left")
            .fillna(0, ["nb_mutations", "nb_ventes_eligibles", "nb_dpe_valides", "nb_dpe_fg"]))
    assez_ventes = F.col("nb_ventes_eligibles") >= SEUIL_EFFECTIF
    last = transactions.agg(F.max("date_mutation")).first()[0]
    return mart.select(
        *territoires.columns, "annee",
        (F.lit(last.year) > F.col("annee")).alias("ventes_annee_complete") if last.month < 12
        else (F.lit(last.year) >= F.col("annee")).alias("ventes_annee_complete"),
        "nb_mutations", "nb_ventes_eligibles", "valeur_eligible", "surface_eligible",
        F.when(assez_ventes, F.round("_mediane", 0)).alias("prix_m2_median"),
        F.when(assez_ventes, F.round(F.col("valeur_eligible") / F.col("surface_eligible"), 0))
        .alias("prix_m2_pondere"),
        "nb_dpe_valides", "nb_dpe_fg",
        F.when(F.col("nb_dpe_valides") >= SEUIL_EFFECTIF,
               F.round(F.col("nb_dpe_fg") / F.col("nb_dpe_valides"), 4)).alias("part_fg_observee"),
    )


def revisions(new: DataFrame, old: DataFrame | None, causes: dict[str, str]) -> DataFrame:
    """Chiffres qui ont changé depuis la publication précédente, avec la cause établie pour chacun."""
    def long(mart: DataFrame, name: str) -> DataFrame:
        pairs = ", ".join(f"'{i}', CAST({i} AS double)" for i in INDICATEURS)
        return mart.select("code_commune", "nom_commune", "code_departement", "annee",
                           F.expr(f"stack({len(INDICATEURS)}, {pairs}) AS (indicateur, {name})"))

    keys = ["code_commune", "annee", "indicateur"]
    after = long(new, "valeur_apres")
    before = (long(old, "valeur_avant").drop("nom_commune", "code_departement") if old is not None
              else after.select(*keys, F.col("valeur_apres").alias("valeur_avant")))
    cause = F.create_map(*[F.lit(x) for i, d in INDICATEURS.items() for x in (i, causes.get(d, ""))])
    return (after.join(before, keys).where("NOT valeur_apres <=> valeur_avant")
            .withColumn("cause", cause[F.col("indicateur")]))


def cause(old: dict | None, new: dict, dataset: str) -> str:
    """Seules les causes vérifiables sont nommées : la livraison de la source, ou les règles de calcul."""
    if old is None:
        return ""
    source = old[f"{dataset}_snapshot"] != new[f"{dataset}_snapshot"]
    # Le référentiel de territoires et les années demandées font partie des règles de calcul.
    rules = (old["rules_version"], old["scope"]) != (new["rules_version"], new["scope"])
    return {(True, False): "REVISION_SOURCE", (False, True): "CHANGEMENT_CALCUL",
            (True, True): "SOURCE_ET_CALCUL", (False, False): "INEXPLIQUE"}[source, rules]
