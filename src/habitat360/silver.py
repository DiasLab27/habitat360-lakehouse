"""Règles Silver : fonctions pures DataFrame -> DataFrame, testables sans Databricks."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from habitat360.config import DEPARTEMENTS


def _borne(champ: str):
    """Borne de prix du département : un même plafond ne convient pas à Paris et à la Seine-et-Marne."""
    pairs = [F.lit(x) for dep, d in DEPARTEMENTS.items() for x in (dep, getattr(d, champ))]
    return F.create_map(*pairs)[F.col("code_departement")]


def latest_file(df: DataFrame, *keys: str) -> DataFrame:
    """Bronze est en ajout seul : ne garder que le dernier fichier chargé par clé."""
    last = df.groupBy(*keys).agg(F.max_by("_source_file", "_ingested_at").alias("_source_file"))
    return df.join(last, [*keys, "_source_file"], "left_semi")


def current_commune(df: DataFrame, column: str, mergers: DataFrame) -> DataFrame:
    """Remplace le code d'une commune fusionnée par celui de la commune actuelle."""
    codes = mergers.select(F.col("code_commune").alias("_ancien"), F.col("code_actuel").alias("_actuel"))
    return (df.join(F.broadcast(codes), F.col(column) == F.col("_ancien"), "left")
            .withColumn(column, F.coalesce("_actuel", column)).drop("_ancien", "_actuel"))


def transactions(bronze: DataFrame) -> DataFrame:
    """Une ligne par (snapshot_id, id_mutation), avec un motif d'inéligibilité explicite."""
    business = [c for c in bronze.columns if not c.startswith("_")]
    # Ligne strictement identique répétée : doublon ou deux biens jumeaux ? On ne tranche pas.
    rows = bronze.groupBy(*business).agg(F.count("*").alias("copies"))
    principal = F.col("type_local").isin("Maison", "Appartement")
    # Une même habitation est répétée par nature de culture de la parcelle : on l'identifie.
    bien = F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("")) for c in (
        "parcelle_ref", "type_local", "surface_reelle_bati", "nombre_pieces_principales",
        "lot1_numero", "lot2_numero", "lot3_numero", "lot4_numero", "lot5_numero")])
    m = rows.groupBy("snapshot_id", "id_mutation").agg(
        F.min(F.to_date("date_mutation")).alias("date_mutation"),
        F.min("code_commune").alias("code_commune"),
        F.count_distinct("code_commune").alias("nb_communes"),
        F.min("nature_mutation").alias("nature_mutation"),
        F.count_distinct("nature_mutation").alias("nb_natures"),
        F.count_distinct("numero_disposition").alias("nb_dispositions"),
        F.count_distinct("valeur_fonciere").alias("nb_valeurs"),
        F.max(F.expr("try_cast(valeur_fonciere AS decimal(14,2))")).alias("valeur_fonciere"),
        F.count_distinct(F.when(principal, bien)).alias("nb_logements"),
        F.max(F.when(principal, F.col("copies"))).alias("copies_logement"),
        F.count(F.when(F.col("type_local").startswith("Local"), 1)).alias("nb_locaux_activite"),
        F.max(F.when(principal, F.col("type_local"))).alias("type_logement"),
        F.max(F.when(principal, F.expr("try_cast(surface_reelle_bati AS decimal(10,2))"))).alias("surface"),
    )
    m = m.withColumn("code_departement", F.substring("code_commune", 1, 2))
    prix = F.when((F.col("surface") > 0) & (F.col("valeur_fonciere") > 0),
                  F.col("valeur_fonciere").cast("double") / F.col("surface").cast("double"))
    motif = (
        F.when((F.col("nature_mutation") != "Vente") | (F.col("nb_natures") > 1), "NATURE_HORS_PERIMETRE")
        .when(F.col("nb_valeurs") > 1, "VALEURS_INCOMPATIBLES")
        .when(F.col("valeur_fonciere").isNull() | (F.col("valeur_fonciere") <= 0), "VALEUR_ABSENTE")
        .when((F.col("nb_dispositions") > 1) | (F.col("nb_communes") > 1), "MUTATION_COMPLEXE")
        .when(F.col("nb_logements") == 0, "SANS_LOGEMENT")
        .when(F.col("nb_logements") > 1, "PLUSIEURS_LOGEMENTS")
        .when(F.col("copies_logement") > 1, "LOGEMENT_AMBIGU")
        .when(F.col("nb_locaux_activite") > 0, "LOCAL_ACTIVITE")
        .when(F.col("surface").isNull() | (F.col("surface") <= 0), "SURFACE_ABSENTE")
        .when(~F.col("prix_m2").between(_borne("prix_min"), _borne("prix_max")), "PRIX_ATYPIQUE")
    )
    return (m.withColumn("prix_m2", prix).withColumn("motif_ineligibilite", motif)
            .withColumn("eligible", F.col("motif_ineligibilite").isNull())
            .withColumn("annee", F.year("date_mutation"))
            .withColumn("semestre", F.when(F.month("date_mutation") <= 6, 1).otherwise(2)))


def diagnostics(bronze: DataFrame, methodology: DataFrame) -> DataFrame:
    """Une ligne par DPE. La classe publiée n'est jamais recalculée."""
    order = Window.partitionBy("snapshot_id", "numero_dpe").orderBy(F.col("_ingested_at").desc())
    d = bronze.withColumn("_rang", F.row_number().over(order)).where("_rang = 1").drop("_rang")
    replaced = (d.where("coalesce(numero_dpe_remplace, '') <> ''")
                .select("snapshot_id", F.col("numero_dpe_remplace").alias("numero_dpe")).distinct()
                .withColumn("remplace", F.lit(True)))
    d = (d.join(replaced, ["snapshot_id", "numero_dpe"], "left")
         .withColumn("date_dpe", F.to_date("date_etablissement_dpe"))
         .withColumn("surface", F.expr("try_cast(surface_habitable_logement AS decimal(10,2))"))
         .withColumn("conso_ep_m2", F.expr("try_cast(conso_5_usages_par_m2_ep AS double)")))
    d = d.join(F.broadcast(methodology),
               (d.date_dpe >= methodology.valid_from)
               & (methodology.valid_to.isNull() | (d.date_dpe < methodology.valid_to)), "left")
    motif = (
        F.when(F.col("remplace"), "REMPLACE")
        .when(F.col("methode_application_dpe") == "dpe immeuble collectif", "DPE_IMMEUBLE")
        .when(~F.coalesce(F.col("etiquette_dpe"), F.lit("")).rlike("^[A-G]$"), "CLASSE_ABSENTE")
        .when(F.length(F.coalesce(F.col("code_insee_ban"), F.lit(""))) != 5, "COMMUNE_ABSENTE")
        .when(F.col("code_insee_ban") == "75056", "ARRONDISSEMENT_ABSENT")
    )
    return d.select(
        "snapshot_id", F.col("numero_dpe").alias("diagnostic_id"), "date_dpe",
        F.year("date_dpe").alias("annee"), F.when(F.month("date_dpe") <= 6, 1).otherwise(2).alias("semestre"),
        F.col("code_insee_ban").alias("code_commune"),
        F.substring("code_insee_ban", 1, 2).alias("code_departement"),
        F.coalesce("methodology_id", F.lit("UNKNOWN")).alias("methodology_id"),
        F.col("etiquette_dpe").alias("classe_observee"), "etiquette_ges", "type_batiment",
        (F.col("methode_application_dpe").contains("à partir des données DPE immeuble")).alias("derive_immeuble"),
        "surface", "conso_ep_m2", motif.alias("motif_exclusion"), motif.isNull().alias("valide"),
    )
