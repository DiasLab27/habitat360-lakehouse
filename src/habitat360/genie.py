"""Recette de l'agent Genie : ses réponses chiffrées sont comparées à un SQL de référence."""
from __future__ import annotations

import json
import re
import time
from pathlib import Path

import yaml

from habitat360.config import DEPARTEMENTS

TOLERANCE = 0.005
LANGUAGES = {"français": "question", "anglais": "question_en"}
# Mots courants propres à chaque langue : ils suffisent à reconnaître celle d'une phrase.
WORDS = {"français": "le la les des du une est et que qui pas je ne pour dans sur avec cette ces sont",
         "anglais": "the of is are and that this not cannot i it for with from there were was to these"}
TIMEOUT = 180  # secondes sans aucune donnée reçue ; les 60 s par défaut coupent une réponse longue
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


def right_language(text: str, language: str) -> bool:
    """Vrai si le début du texte est dans la langue attendue. La suite peut citer un document en français."""
    words = re.findall(r"[a-zà-ÿ]+", re.sub(r"https?://\S+", " ", text.lower()))[:60]
    counts = {name: sum(w in known.split() for w in words) for name, known in WORDS.items()}
    return counts[language] >= max(counts.values())


def _excerpt(text: str) -> str:
    """Début de la réponse, sans lien : un lien coupé échapperait au masquage des journaux GitHub, qui sont publics."""
    return " ".join(re.sub(r"\(?https?://\S+", "", text).split())[:300]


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


def _tables(markdown: str) -> list[list[str]]:
    """Lignes d'un résultat rendu en tableau Markdown, sans l'en-tête."""
    lines = [line.strip() for line in markdown.splitlines() if line.strip().startswith("|")]
    return [[cell.strip() for cell in line.strip("|").split("|")] for line in lines[2:]]


def _stream(client, path: str, body: dict) -> str:
    """Flux complet de la réponse. Seule une coupure du réseau est retentée, une fois, jamais une réponse fausse."""
    from requests.exceptions import ChunkedEncodingError, ConnectionError, Timeout

    for last in (False, True):
        try:
            return client.api_client.do("POST", path, body=body, raw=True)["contents"].read().decode("utf-8")
        except (ChunkedEncodingError, ConnectionError, Timeout) as error:
            if last:
                raise
            print(f"Réseau coupé ({type(error).__name__}) : la question est reposée une fois")


def ask(client, space_id: str, question: str) -> tuple[list[list[list[str]]] | None, str]:
    """(résultat de chaque requête, ou None si l'agent n'en a exécuté aucune ; réponse rédigée).

    L'agent est interrogé en mode Agent, comme dans l'interface : le mode Chat ne rédige rien après un appel
    à search_documents. Cette API est en bêta ; elle répond toujours par un flux d'événements.
    """
    body = {"model": "genie-agent", "stream": True, "input": [
        {"type": "message", "role": "user", "content": [{"type": "input_text", "text": question}]}]}
    stream = _stream(client, f"/api/2.0/genie/agents/{space_id}/responses", body)
    events = [json.loads(line[5:]) for line in stream.splitlines()
              if line.startswith("data:") and line[5:].strip() not in ("", "[DONE]")]
    done = next((e["response"] for e in events if e.get("type") == "response.completed"), None)
    if done is None:
        raise RuntimeError(f"Genie n'a pas répondu à « {question} » : {events[-1:] or 'flux vide'}")
    queried = any(item["type"] == "function_call" for item in done["output"])
    tables = [_tables(item["output"]) for item in done["output"] if item["type"] == "function_call_output"]
    text = " ".join(c.get("text", "") for item in done["output"] if item["type"] == "message" for c in item["content"])
    return tables if queried else None, text


def evaluate(catalog: str, space_id: str, warehouse_id: str, benchmark: Path, client=None) -> None:
    if client is None:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.core import Config

        client = WorkspaceClient(config=Config(http_timeout_seconds=TIMEOUT))
    failures = []
    cases = yaml.safe_load(benchmark.read_text(encoding="utf-8"))
    published = {row[0] for row in _sql(
        client, warehouse_id, f"SELECT DISTINCT code_departement FROM {catalog}.gold.dim_territoire")}
    if missing := sorted(set(DEPARTEMENTS) - published):
        for case in (c for c in cases if c.get("region")):
            print(f"IGNORÉE {case['question']} (départements non publiés : {', '.join(missing)})")
        cases = [c for c in cases if not c.get("region")]
    # Chaque langue est jugée seule : une moyenne cacherait un agent faible en anglais.
    for language, field in LANGUAGES.items():
        score, refused, misspoken = [], [], []
        for case in cases:
            tables, text = ask(client, space_id, case[field])
            if case.get("refus"):
                ok = tables is None
                refused.append(ok)
            elif case.get("document"):
                words = case["mots_en" if field == "question_en" else "mots"]
                ok = case["document"] in text and all(
                    any(w.lower() in text.lower() for w in word.split("|")) for word in words)
                score.append(ok)
            else:
                expected = _sql(client, warehouse_id, case["sql"].replace("{catalog}", catalog))
                ok = any(matches(expected, rows) for rows in tables or [])
                score.append(ok)
            if not right_language(text, language):
                misspoken.append(case[field])
            print("OK " if ok else "KO ", case[field], "->", _excerpt(text))
        rate = sum(score) / len(score)
        print(f"{language} : exactitude {rate:.0%} (minimum {SCORE_MIN:.0%}), refus {sum(refused)}/{len(refused)}, "
              f"mauvaise langue {len(misspoken)} {misspoken or ''}")
        if rate < SCORE_MIN or not all(refused) or misspoken:
            failures.append(language)
    if failures:
        raise RuntimeError(f"recette Genie refusée ({', '.join(failures)}) : corriger les instructions ou les Metric Views")
