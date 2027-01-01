"""Recette de l'agent Genie : ses réponses chiffrées sont comparées à un SQL de référence."""
from __future__ import annotations

import time
from pathlib import Path

import yaml

TOLERANCE = 0.005
LANGUAGES = {"français": "question", "anglais": "question_en"}
SCORE_MIN = 0.8  # Genie n'est pas déterministe ; les refus, eux, doivent tous être respectés


def _numbers(rows: list[list]) -> list[float]:
    found = []
    for row in rows or []:
        for cell in row:
            try:
                found.append(float(cell))
            except (TypeError, ValueError):
                continue
    return found


def matches(expected: list[list], got: list[list]) -> bool:
    """Chaque nombre attendu doit figurer dans la réponse (Genie peut ajouter des colonnes)."""
    wanted, seen = _numbers(expected), _numbers(got)
    return bool(wanted) and len(got) == len(expected) and all(
        any(abs(w - s) <= max(abs(w) * TOLERANCE, 1e-9) for s in seen) for w in wanted)


def _sql(client, warehouse_id: str, statement: str) -> list[list]:
    from databricks.sdk.service.sql import StatementState

    result = client.statement_execution.execute_statement(statement, warehouse_id, wait_timeout="50s")
    while result.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        result = client.statement_execution.get_statement(result.statement_id)
    if result.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL de référence en échec : {result.status.error}")
    return (result.result.data_array if result.result else None) or []


def ask(client, space_id: str, question: str) -> tuple[list[list] | None, str]:
    """(lignes renvoyées, ou None si Genie n'a rien calculé ; texte)."""
    message = client.genie.start_conversation_and_wait(space_id, question)
    rows, text = None, []
    for item in message.attachments or []:
        if item.query:
            reply = client.genie.get_message_attachment_query_result(
                space_id, message.conversation_id, message.message_id or message.id, item.attachment_id)
            result = reply.statement_response.result
            rows = (result.data_array if result else None) or []
        elif item.text:
            text.append(item.text.content or "")
    return rows, " ".join(text)


def evaluate(catalog: str, space_id: str, warehouse_id: str, benchmark: Path, client=None) -> None:
    if client is None:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()
    failures = []
    cases = yaml.safe_load(benchmark.read_text(encoding="utf-8"))
    # Chaque langue est jugée seule : une moyenne cacherait un agent faible en anglais.
    for language, field in LANGUAGES.items():
        score, refused = [], []
        for case in cases:
            rows, text = ask(client, space_id, case[field])
            if case.get("refus"):
                ok = rows is None
                refused.append(ok)
            else:
                expected = _sql(client, warehouse_id, case["sql"].replace("{catalog}", catalog))
                ok = rows is not None and matches(expected, rows)
                score.append(ok)
            print("OK " if ok else "KO ", case[field], "->", rows if rows is not None else text[:200])
        rate = sum(score) / len(score)
        print(f"{language} : exactitude {rate:.0%} (minimum {SCORE_MIN:.0%}), refus {sum(refused)}/{len(refused)}")
        if rate < SCORE_MIN or not all(refused):
            failures.append(language)
    if failures:
        raise RuntimeError(f"recette Genie refusée ({', '.join(failures)}) : corriger les instructions ou les Metric Views")
