import io
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec

import pytest
import requests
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
                                     {"question": "adresse", "question_en": "address", "refus": True},
                                     {"question": "doc", "question_en": "doc_en", "document": "n.pdf",
                                      "mots": ["avril"], "mots_en": ["April"]}]))
    client = create_autospec(WorkspaceClient)
    monkeypatch.setattr(genie, "_sql", lambda *_: [["Créteil", "4321.0"]])
    answers = {"q": ([[["4320.5"]]], ""), "adresse": (None, "Je ne donne pas d'adresse."),
               "q_en": ([[["4321"]]], ""), "address": (None, "I cannot share an address."),
               "doc": ([[["n.pdf", "2"]]], "En avril (n.pdf)."), "doc_en": ([[["n.pdf", "2"]]], "In April (n.pdf).")}
    monkeypatch.setattr(genie, "ask", lambda c, s, q: answers[q])
    genie.evaluate("h", "s", "w", bench, client)
    for question, bad in (("q", ([[["5000"]]], "")), ("q", (None, "")), ("adresse", ([[["x"]]], "")),
                          ("q_en", ([[["5000"]]], "")), ("address", ([[["x"]]], "")),
                          ("address", (None, "Je ne peux pas répondre, les données sont anonymes.")),
                          ("doc", ([[["n.pdf", "2"]]], "En avril.")), ("doc_en", ([[["n.pdf", "2"]]], "In May (n.pdf).")),
                          ("q_en", ([[["4321"]]], "Le nombre de ventes est de 4321 pour la commune."))):
        with monkeypatch.context() as patch:
            patch.setitem(answers, question, bad)
            with pytest.raises(RuntimeError, match="refusée"):
                genie.evaluate("h", "s", "w", bench, client)


def test_genie_is_read_in_agent_mode():
    output = [{"type": "function_call"}, {"type": "function_call_output", "output": "**T**\n\n| a | n |\n| --- | --- |\n| x | 5.0 |"},
              {"type": "message", "content": [{"type": "output_text", "text": "Cinq."}]}]
    client = create_autospec(WorkspaceClient)

    def reply(*events):
        flux = "".join(f"event: e\ndata: {json.dumps(e)}\n\n" for e in events) + "data: [DONE]\n"
        client.api_client.do.return_value = {"contents": io.BytesIO(flux.encode())}

    reply({"type": "response.created"}, {"type": "response.completed", "response": {"output": output}})
    assert genie.ask(client, "s", "q") == ([[["x", "5.0"]]], "Cinq.")
    reply({"type": "response.completed", "response": {"output": output[2:]}})
    assert genie.ask(client, "s", "q") == (None, "Cinq.")
    reply({"type": "response.failed"})
    with pytest.raises(RuntimeError, match="pas répondu"):
        genie.ask(client, "s", "q")


def test_genie_question_is_asked_again_only_once_after_a_network_cut():
    cut = MagicMock(**{"read.side_effect": requests.exceptions.ConnectionError("Read timed out.")})
    flux = b'data: {"type": "response.completed", "response": {"output": []}}\n'
    client = create_autospec(WorkspaceClient)
    client.api_client.do.side_effect = [{"contents": cut}, {"contents": io.BytesIO(flux)}]
    assert genie.ask(client, "s", "q") == (None, "")
    client.api_client.do.side_effect = [{"contents": cut}, {"contents": cut}]
    with pytest.raises(requests.exceptions.ConnectionError):
        genie.ask(client, "s", "q")
    assert client.api_client.do.call_count == 4


def test_regional_genie_questions_wait_for_the_eight_departements(monkeypatch, tmp_path, capsys):
    bench = tmp_path / "b.yml"
    bench.write_text(yaml.safe_dump([
        {"question": "q", "question_en": "q", "sql": "SELECT 1"},
        {"question": "région", "question_en": "region", "sql": "SELECT 1", "region": True}]))
    asked, published = [], [["94"]]
    monkeypatch.setattr(genie, "_sql", lambda c, w, s: published if "DISTINCT" in s else [["5"]])
    monkeypatch.setattr(genie, "ask", lambda c, s, q: asked.append(q) or ([[["5"]]], ""))
    genie.evaluate("h", "s", "w", bench, create_autospec(WorkspaceClient))
    assert asked == ["q", "q"] and "IGNORÉE région" in capsys.readouterr().out
    published[:] = [[dep] for dep in config.DEPARTEMENTS]
    asked.clear()
    genie.evaluate("h", "s", "w", bench, create_autospec(WorkspaceClient))
    assert asked == ["q", "région", "q", "region"]


def test_genie_excerpts_never_show_a_link():
    url = "https://adb-123.19.azuredatabricks.net/genie/rooms/1?o=123"
    text = f"**603 ventes** \\[[1]({url})\\]. Voir {url} " + "x " * 120 + f"[2]({url})"
    assert "adb-" not in genie._excerpt(text) and "o=123" not in genie._excerpt(text)
    assert genie._excerpt(text).startswith("**603 ventes**") and len(genie._excerpt(text)) <= 300
