"""Règles par ligne avec DQX : annoter, séparer la quarantaine, compter chaque règle."""
from __future__ import annotations

from importlib.resources import files

import yaml
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from habitat360.config import QUARANTAINE_MAX
from habitat360.quality import Check


def load_rules(table: str) -> list[dict]:
    rules = yaml.safe_load(files("habitat360").joinpath("rules", f"{table}.yml").read_text(encoding="utf-8"))
    status = DQEngine.validate_checks(rules)
    if status.has_errors:
        raise ValueError(f"règles {table} : {status.errors}")
    return rules

def apply(df: DataFrame, table: str, communes: DataFrame, run_id: str,
          client: WorkspaceClient | None = None) -> tuple[DataFrame, DataFrame, list[Check]]:
    """Renvoie (lignes acceptées, quarantaine, contrôles). Une alerte ne retire jamais une ligne."""
    rules = load_rules(table)
    engine = DQEngine(client or WorkspaceClient(), df.sparkSession)
    checked = engine.apply_checks_by_metadata(df, rules, ref_dfs={"communes": communes}).cache()

    def names(column: str):
        return F.coalesce(F.transform(column, lambda e: e["name"]), F.array().cast("array<string>"))

    counts = checked.agg(F.count("*"), F.count("_errors"), *(
        F.count_if(F.array_contains(F.concat(names("_errors"), names("_warnings")), r["name"])) for r in rules
    )).first()
    total, rejected, *found = counts
    checks = [Check(f"dqx_{r['criticality']}_{r['name']}", n == 0, str(n), "0", blocking=False)
              for r, n in zip(rules, found, strict=True)]
    rate = rejected / total if total else 0.0
    checks.append(Check("dqx_taux_quarantaine", rate <= QUARANTAINE_MAX, f"{rate:.4f}", f"<= {QUARANTAINE_MAX}"))
    # DQEngine.get_invalid() renvoie aussi les lignes en simple alerte : on filtre sur les erreurs.
    quarantine = checked.where("_errors IS NOT NULL").select(
        *df.columns, names("_errors").alias("regles"),
        F.transform("_errors", lambda e: e["message"]).alias("messages"), F.lit(run_id).alias("run_id"))
    return engine.get_valid(checked), quarantine, checks
