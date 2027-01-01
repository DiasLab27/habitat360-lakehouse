"""Périmètre et seuils. Tout changement passe par une PR : rules_version() le trace dans chaque publication."""
from __future__ import annotations

import hashlib
from importlib.resources import files
from typing import NamedTuple


class Departement(NamedTuple):
    nom: str
    prix_min: int           # €/m² : en dehors des bornes, la vente est gardée mais non éligible
    prix_max: int
    communes_ventes: float  # part minimale des communes ayant au moins une mutation
    communes_dpe: float     # part minimale des communes ayant au moins un DPE valide


DEPARTEMENTS = {
    "75": Departement("Paris", 1000, 40000, 1.0, 1.0),
    "77": Departement("Seine-et-Marne", 500, 25000, 0.90, 0.90),
    "78": Departement("Yvelines", 500, 25000, 0.90, 0.90),
    "91": Departement("Essonne", 500, 25000, 0.90, 0.90),
    "92": Departement("Hauts-de-Seine", 1000, 25000, 1.0, 1.0),
    "93": Departement("Seine-Saint-Denis", 500, 25000, 1.0, 1.0),
    "94": Departement("Val-de-Marne", 1000, 25000, 1.0, 1.0),
    "95": Departement("Val-d'Oise", 500, 25000, 0.90, 0.90),
}
SEUIL_EFFECTIF = 10       # en dessous, aucun prix, montant ni taux n'est publié
COUVERTURE_MIN = 0.50     # part des mutations éligibles, par département
DPE_VALIDES_MIN = 0.80    # part des DPE valides, par département
BAISSE_MAX = 0.10         # baisse tolérée par département et par an face à la version approuvée
QUARANTAINE_MAX = 0.01    # au-delà, le problème vient de la livraison et non de quelques lignes
RELEASES_CONSERVEES = 6


def rules_version() -> str:
    """Empreinte du code et des règles qui déterminent les chiffres publiés."""
    root = files("habitat360")
    names = ["config.py", "silver.py", "gold.py", "methodology.py", "rules/transactions.yml", "rules/diagnostics.yml"]
    content = b"".join(root.joinpath(n).read_bytes().replace(b"\r\n", b"\n") for n in names)
    return hashlib.sha256(content).hexdigest()[:12]
