from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec

import pytest
import yaml
from databricks.sdk import WorkspaceClient

from habitat360 import cli, config, genie, gold, ops, quality


def tx(spark, rows):
    return spark.createDataFrame([("s", *r) for r in rows],
                                 "snapshot_id string, id_mutation string, code_departement string, "
                                 "code_commune string, annee int, eligible boolean")


def failed(checks):
    return {c.name for c in checks if c.blocking and not c.passed}


def test_each_department_is_checked_even_when_absent(spark):
    df = tx(spark, [(f"M{i}", "94", "94028", 2025, True) for i in range(10)])
    assert not failed(quality.check_transactions(df, None, {"94": 1}, [2025]))
    assert failed(quality.check_transactions(df, None, {"94": 1, "75": 20}, [2025])) == {
        "part_eligible_75", "part_communes_75"}
    assert failed(quality.check_transactions(df, None, {"94": 47}, [2025])) == {"part_communes_94"}


def test_a_drop_in_one_department_is_not_hidden_by_the_region(spark):
    big = [(f"B{i}", "75", "75101", 2025, True) for i in range(200)]
    small = [(f"S{i}", "94", "94028", 2025, True) for i in range(10)]
    old = tx(spark, big + small)
    new = tx(spark, big + small[:8])
    assert failed(quality.check_transactions(new, old, {"75": 1, "94": 1}, [2025])) == {"volume_94_2025"}
    # Une année qui n'est plus demandée n'est pas une baisse.
    assert not failed(quality.check_transactions(new, old, {"75": 1, "94": 1}, [2026]))


def test_cause_names_only_what_is_verifiable():
    old = {"dvf_snapshot": "a", "rules_version": "1", "scope": "94|2025"}
    assert gold.cause(old, old, "dvf") == "INEXPLIQUE"
    assert gold.cause(old, old | {"dvf_snapshot": "b"}, "dvf") == "REVISION_SOURCE"
    assert gold.cause(old, old | {"rules_version": "2"}, "dvf") == "CHANGEMENT_CALCUL"
    assert gold.cause(old, old | {"dvf_snapshot": "b", "scope": "75"}, "dvf") == "SOURCE_ET_CALCUL"
    assert gold.cause(None, old, "dvf") == ""


def test_scope_accepts_only_the_region():
    assert cli._departements("idf") == list(config.DEPARTEMENTS)
    assert cli._departements("94,75") == ["75", "94"]
    with pytest.raises(SystemExit):
        cli.main(["setup", "--departements", "13"])


def test_preflight_blocks_an_unreadable_bronze_and_an_old_runtime(spark, tmp_path):
    spark.sql("CREATE DATABASE IF NOT EXISTS probe")
    assert failed(ops.probe(spark, "probe", tmp_path, "16.4")) == {"runtime"}
    assert failed(ops.probe(spark, "absent", tmp_path / "x", None)) == {"schema_bronze_lisible", "depot_accessible"}
    for runtime in ("17.3", "18.2", "18.x", None):
        assert not failed(ops.probe(spark, "probe", tmp_path, runtime))


def test_finalize_records_then_fails_when_a_task_failed(monkeypatch):
    seen = []
    monkeypatch.setattr(cli, "_spark", lambda: None)
    monkeypatch.setattr(ops, "record_run", lambda spark, a, status, states: seen.append(status))
    cli.main(["finalize", "--states", "silver=success,gold=success"])
    with pytest.raises(RuntimeError, match="gold"):
        cli.main(["finalize", "--states", "silver=failed,gold=upstream_failed"])
    assert seen == ["SUCCESS", "FAILED"]


def test_readers_never_reach_row_level_schemas():
    spark = MagicMock()
    spark.sql.side_effect = lambda s: SimpleNamespace(
        collect=lambda: [("analystes", "SELECT", "SCHEMA", "x")] if s.endswith("h.silver") else [])
    assert failed(ops.grant_readers(spark, "h", "analystes")) == {"acces_interdit_silver"}
    granted = [c.args[0] for c in spark.sql.call_args_list if c.args[0].startswith("GRANT")]
    assert not [s for s in granted if "fact_" in s or ".silver" in s or ".store" in s or ".ops" in s]


def test_genie_answers_are_compared_with_reference_sql(monkeypatch, tmp_path):
    bench = tmp_path / "b.yml"
    bench.write_text(yaml.safe_dump([{"question": "q", "question_en": "q_en", "sql": "SELECT 1"},
                                     {"question": "adresse", "question_en": "address", "refus": True}]))
    client = create_autospec(WorkspaceClient)
    monkeypatch.setattr(genie, "_sql", lambda *_: [["Créteil", "4321.0"]])
    answers = {"q": ([["4320.5"]], ""), "adresse": (None, "Je ne donne pas d'adresse."),
               "q_en": ([["4321"]], ""), "address": (None, "I cannot share an address.")}
    monkeypatch.setattr(genie, "ask", lambda c, s, q: answers[q])
    genie.evaluate("h", "s", "w", bench, client)
    for question, bad in (("q", ([["5000"]], "")), ("q", (None, "")), ("adresse", ([["x"]], "")),
                          ("q_en", ([["5000"]], "")), ("address", ([["x"]], ""))):
        with monkeypatch.context() as patch:
            patch.setitem(answers, question, bad)
            with pytest.raises(RuntimeError, match="refusée"):
                genie.evaluate("h", "s", "w", bench, client)
