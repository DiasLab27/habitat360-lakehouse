# Indicateurs

Une valeur vide signifie moins de 10 observations. Les seuils sont dans `src/habitat360/config.py`.

| Indicateur | Définition | À ne pas en conclure |
|---|---|---|
| `nb_ventes_eligibles` | Mutations « Vente », une seule commune et disposition, un seul logement, prix et surface connus, prix dans les bornes du département | Le nombre total de ventes |
| `prix_m2_median` | Médiane du prix au m² des ventes éligibles, dépendances comprises dans le prix | L'estimation d'un bien |
| `prix_m2_pondere` | Somme des prix divisée par la somme des surfaces | Égal à la médiane |
| `taux_couverture` | Ventes éligibles sur toutes les mutations | Un taux d'erreur |
| `nb_dpe_valides` | DPE non remplacés, hors DPE d'immeuble, avec classe et commune | Un nombre de logements distincts |
| `part_fg_observee` | Classes F et G sur DPE valides | La part de passoires du parc |
| `parc_logements` | Logements au recensement INSEE | |
| `dpe_pour_100_logements` | Diagnostics par an pour 100 logements | La part de logements diagnostiqués : un logement peut compter plusieurs fois |

**Origine du DPE.** Un DPE d'immeuble est recopié sur chaque appartement. Dans les communes de grands ensembles, ces
DPE déduits dominent et font baisser la part F/G. La dimension `origine` les sépare.

**Méthode du DPE.** La classe publiée n'est jamais recalculée. `dim_dpe_methodology` rattache chaque diagnostic aux
règles en vigueur à sa date, dont le coefficient de l'électricité abaissé à 1,9 en 2026 puis 1,7 en 2027.

**Révisions.** `mart_revision.cause` vaut `REVISION_SOURCE`, `CHANGEMENT_CALCUL` ou `SOURCE_ET_CALCUL`. Un changement
de périmètre, d'années ou de millésime compte comme un changement de calcul. Les deux causes ne sont pas départagées
quand elles surviennent ensemble : publiez une nouvelle règle avant ou après une livraison, pas en même temps.

**Limite du masquage.** Il empêche de lire un petit effectif, pas de le déduire en soustrayant deux résultats. Les
sources étant déjà publiques, le risque est faible, mais il doit être réexaminé avant toute ouverture au public.
