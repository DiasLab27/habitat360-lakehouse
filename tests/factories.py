"""Lignes synthétiques au format Bronze."""
from datetime import datetime

from habitat360 import collectors

DVF = ["snapshot_id", "parcelle_ref", *collectors.DVF_COLUMNS, "_source_file", "_ingested_at"]


def dvf(mutation="M1", type_local="Appartement", surface="60", valeur="300000", snapshot="2026-10-20",
        culture="sols", lot="1", nature="Vente", commune="94028", disposition="000001", fichier="a"):
    values = dict.fromkeys(DVF, "") | {
        "snapshot_id": snapshot, "parcelle_ref": "p", "id_mutation": mutation, "date_mutation": "2025-03-01",
        "numero_disposition": disposition, "nature_mutation": nature, "valeur_fonciere": valeur,
        "code_commune": commune, "code_departement": commune[:2], "lot1_numero": lot, "type_local": type_local, "surface_reelle_bati": surface,
        "nature_culture": culture, "_source_file": fichier,
        "_ingested_at": datetime(2026, 11, 1 if fichier == "a" else 2)}
    return tuple(values[c] or None for c in DVF)


DPE = ["snapshot_id", *collectors.DPE_COLUMNS]


def dpe(numero, jour="2025-05-01", classe="F", remplace=None, methode="dpe appartement individuel",
        commune="94028"):
    values = dict.fromkeys(DPE) | {
        "snapshot_id": "2026-12-01", "numero_dpe": numero, "numero_dpe_remplace": remplace,
        "date_etablissement_dpe": jour, "etiquette_dpe": classe, "methode_application_dpe": methode,
        "surface_habitable_logement": "50", "conso_5_usages_par_m2_ep": "300", "code_insee_ban": commune,
        "code_departement_ban": commune[:2]}
    return (*(values[c] for c in DPE), datetime(2026, 12, 1))
