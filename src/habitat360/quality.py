"""Contrôles d'une livraison entière, département par département (les règles par ligne sont dans dqx.py).

Un échec empêche l'approbation : la dernière version approuvée reste publiée.
"""
from __future__ import annotations

from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from habitat360.config import BAISSE_MAX, COUVERTURE_MIN, DEPARTEMENTS, DPE_VALIDES_MIN


class QualityError(RuntimeError):
    pass


class Check(NamedTuple):
    name: str
    passed: bool
    value: str
    expected: str
    blocking: bool = True


def enforce(checks: list[Check]) -> None:
    failed = [f"{c.name} : {c.value}, attendu {c.expected}" for c in checks if c.blocking and not c.passed]
    if failed:
        raise QualityError("; ".join(failed))


def at_least(name: str, value, minimum) -> Check:
    return Check(name, (value or 0) >= minimum, str(value), f">= {minimum}")


def _volumes(df: DataFrame) -> dict[tuple[str, int], int]:
    return {(r[0], r[1]): r[2] for r in df.groupBy("code_departement", "annee").count().collect()}


def check_snapshot(candidate: DataFrame, active: DataFrame | None, communes: dict[str, int], *,
                   key: str, usable: str, minimum: float, share: str, years: list[int]) -> list[Check]:
    """key : identifiant ; usable : colonne booléenne dont la part est contrôlée ; share : seuil de communes.

    Chaque département attendu est contrôlé, y compris s'il est absent : aucun total régional ne peut donc
    être publié avec un département manquant.
    """
    total = candidate.agg(F.count("*").alias("lignes"),
                          F.count_distinct("snapshot_id", key).alias("cles")).first()
    checks = [at_least("lignes", total.lignes, 1),
              Check("grain_unique", total.lignes == total.cles, str(total.cles), str(total.lignes))]
    found = {r.code_departement: r for r in candidate.groupBy("code_departement").agg(
        F.avg(F.col(usable).cast("double")).alias("part"),
        F.count_distinct(F.when(F.col(usable), F.col("code_commune"))).alias("communes")).collect()}
    for dep, expected in communes.items():
        row = found.get(dep)
        checks.append(at_least(f"part_{usable}_{dep}", round(row.part, 4) if row else 0, minimum))
        checks.append(at_least(f"part_communes_{dep}", round(row.communes / expected, 4) if row else 0,
                               getattr(DEPARTEMENTS[dep], share)))
    if active is not None:
        current = _volumes(candidate)
        for (dep, year), count in sorted(_volumes(active).items()):
            if dep in communes and year in years:
                checks.append(at_least(f"volume_{dep}_{year}", current.get((dep, year), 0),
                                       round(count * (1 - BAISSE_MAX))))
    return checks


def check_transactions(candidate: DataFrame, active: DataFrame | None, communes: dict[str, int],
                       years: list[int]) -> list[Check]:
    return check_snapshot(candidate, active, communes, key="id_mutation", usable="eligible",
                          minimum=COUVERTURE_MIN, share="communes_ventes", years=years)


def check_diagnostics(candidate: DataFrame, active: DataFrame | None, communes: dict[str, int],
                      years: list[int]) -> list[Check]:
    return check_snapshot(candidate, active, communes, key="diagnostic_id", usable="valide",
                          minimum=DPE_VALIDES_MIN, share="communes_dpe", years=years)
