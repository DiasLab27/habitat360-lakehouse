"""Collecte : télécharge, vérifie, archive l'original, filtre, minimise, puis dépose un CSV dans _source/.

La Landing Zone existante prend le relais (contrats de type « folder »).
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import json
import re
import shutil
import tempfile
import time
import urllib.parse
import urllib.request
import zipfile
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path

import yaml

from habitat360.config import DEPARTEMENTS

DVF_API = "https://www.data.gouv.fr/api/1/datasets/demandes-de-valeurs-foncieres-geolocalisees/"
DPE_LINES = "https://data.ademe.fr/data-fair/api/v1/datasets/meg-83tjwtg8dyz4vv7h1dqe/lines"

# Ni adresse, ni coordonnées : seules les colonnes utiles aux règles sortent de la collecte.
DVF_COLUMNS = [
    "id_mutation", "date_mutation", "numero_disposition", "nature_mutation", "valeur_fonciere",
    "code_commune", "code_departement", "lot1_numero", "lot2_numero", "lot3_numero", "lot4_numero",
    "lot5_numero", "nombre_lots", "type_local", "surface_reelle_bati", "nombre_pieces_principales",
    "nature_culture", "nature_culture_speciale", "surface_terrain",
]
DPE_COLUMNS = [
    "numero_dpe", "numero_dpe_remplace", "date_etablissement_dpe", "version_dpe",
    "methode_application_dpe", "type_batiment", "etiquette_dpe", "etiquette_ges",
    "surface_habitable_logement", "conso_5_usages_par_m2_ep", "code_insee_ban", "code_departement_ban",
]


def sources() -> dict:
    return yaml.safe_load(files("habitat360").joinpath("sources.yml").read_text(encoding="utf-8"))


def _open(url: str, attempts: int = 5):
    request = urllib.request.Request(url, headers={"User-Agent": "habitat360-collector"})
    for attempt in range(attempts):
        try:
            return urllib.request.urlopen(request, timeout=120)
        except OSError as exc:
            code = getattr(exc, "code", None)
            if attempt == attempts - 1 or (code and code < 500 and code != 429):
                raise
            time.sleep(2**attempt)
    raise AssertionError("unreachable")


def _digest(path: Path, algorithm: str = "sha256") -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, algorithm).hexdigest()


def _download(url: str, path: Path, checksum: dict | None = None) -> Path:
    with _open(url) as response, path.open("wb") as out:
        shutil.copyfileobj(response, out, 1 << 20)
    if checksum and checksum.get("value") and _digest(path, checksum["type"]) != checksum["value"]:
        raise ValueError(f"{path.name} : empreinte différente de celle attendue, fichier corrompu ou remplacé")
    return path


def _put(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)


def _manifest_path(out: Path, target: Path) -> Path:
    return out / "_manifests" / f"{target.stem}.json"


def _done(out: Path, target: Path) -> bool:
    """Le manifeste est écrit en dernier : sa présence prouve que le dépôt est complet."""
    return target.exists() and _manifest_path(out, target).exists()


def _deposit(out: Path, target: Path, local: Path, **fields) -> None:
    _put(local, target)
    record = {"file_name": target.name, "sha256": _digest(local), "size_bytes": local.stat().st_size,
              "fetched_at": datetime.now(UTC).isoformat(timespec="seconds"), **fields}
    manifest = _manifest_path(out, target)
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
    print(f"{target.name}: {fields['rows']} lignes")


def _write(path: Path, header: list[str], rows: Iterable[list]) -> int:
    count = 0
    with path.open("w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(header)
        for row in rows:
            writer.writerow(row)
            count += 1
    if not count:
        raise ValueError(f"aucune ligne pour {path.name} : source vide ou filtre incorrect")
    return count


# --- DVF ---------------------------------------------------------------------------------------------

def dvf_split(lines: Iterable[str], departements: list[str], snapshot_id: str, folder: Path) -> dict[str, int]:
    """Une seule lecture du fichier national, un CSV minimisé par département."""
    counts = dict.fromkeys(departements, 0)
    with ExitStack() as stack:
        writers = {}
        for dep in departements:
            handle = stack.enter_context((folder / f"{dep}.csv").open("w", encoding="utf-8", newline=""))
            writers[dep] = csv.writer(handle, lineterminator="\n")
            writers[dep].writerow(["snapshot_id", "parcelle_ref", *DVF_COLUMNS])
        for row in csv.DictReader(lines):
            dep = row["code_departement"]
            if dep in writers:
                parcelle = hashlib.sha256(row["id_parcelle"].encode()).hexdigest()[:16]
                writers[dep].writerow([snapshot_id, parcelle, *(row[c] for c in DVF_COLUMNS)])
                counts[dep] += 1
    if missing := [dep for dep, n in counts.items() if not n]:
        raise ValueError(f"aucune ligne DVF pour {missing}")
    return counts


def collect_dvf(out: Path, archive: Path, years: list[int], departements: list[str]) -> None:
    with _open(DVF_API) as response:
        dataset = json.load(response)
    found: dict[int, list[dict]] = {}
    for resource in dataset["resources"]:
        # « DVF 2025 » ou « DVF 2026 (1er semestre) », mais pas « DVF juillet 2021 - juin 2026 ».
        if match := re.match(r"DVF (\d{4})(?: \(|$)", resource["title"]):
            found.setdefault(int(match[1]), []).append(resource)
    if missing := [y for y in years if len(found.get(y, [])) != 1]:
        raise ValueError(f"DVF {missing} introuvable : vérifier la page data.gouv.fr")
    # Un seul identifiant pour toute la livraison, même si les fichiers annuels ont des dates différentes.
    snapshot = max(found[y][0]["last_modified"][:10] for y in years)
    for year in years:
        resource = found[year][0]
        targets = {d: out / "dvf" / f"dvf_{d}_{year}_{snapshot}.csv" for d in departements}
        if all(_done(out, t) for t in targets.values()):
            print(f"DVF {year} ({snapshot}) déjà déposé")
            continue
        with tempfile.TemporaryDirectory() as tmp:
            checksum = resource.get("checksum")
            raw = _download(resource["url"], Path(tmp) / f"dvf_{year}_{snapshot}.csv.gz", checksum)
            # La DGFiP supprime les anciennes livraisons : l'original archivé est la seule preuve durable.
            _put(raw, archive / "dvf" / snapshot / raw.name)
            with gzip.open(raw, "rt", encoding="utf-8", newline="") as lines:
                counts = dvf_split(lines, departements, snapshot, Path(tmp))
            for dep, target in targets.items():
                _deposit(out, target, Path(tmp) / f"{dep}.csv", source_id="dvf", release_id=snapshot,
                         period=str(year), rows=counts[dep], url=resource["url"],
                         source_checksum=f"{checksum['type']}:{checksum['value']}" if checksum else None,
                         license=dataset.get("license"))


# --- DPE ---------------------------------------------------------------------------------------------

def dpe_rows(years: list[int], departement: str, snapshot_id: str) -> Iterator[list]:
    query = (f"code_departement_ban:{departement} AND "
             f"date_etablissement_dpe:[{min(years)}-01-01 TO {max(years)}-12-31]")
    # JSON et non CSV : l'export CSV de l'ADEME renvoie des libellés avec des espaces.
    url = DPE_LINES + "?" + urllib.parse.urlencode(
        {"size": 10000, "qs": query, "select": ",".join(DPE_COLUMNS)})
    expected, seen = None, 0
    while url:
        with _open(url) as response:
            page = json.load(response)
        expected = page.get("total", expected)
        for row in page["results"]:
            seen += 1
            yield [snapshot_id, *(row.get(c, "") for c in DPE_COLUMNS)]
        url = page.get("next")
    if seen != expected:
        raise ValueError(f"collecte DPE {departement} incomplète : {seen} lignes reçues, {expected} annoncées")


def collect_dpe(out: Path, years: list[int], departements: list[str], snapshot_id: str) -> None:
    def one(dep: str) -> None:
        target = out / "dpe" / f"dpe_{dep}_{min(years)}_{max(years)}_{snapshot_id}.csv"
        if _done(out, target):
            return
        with tempfile.TemporaryDirectory() as tmp:
            local = Path(tmp) / target.name
            count = _write(local, ["snapshot_id", *DPE_COLUMNS], dpe_rows(years, dep, snapshot_id))
            _deposit(out, target, local, source_id="dpe", release_id=snapshot_id,
                     period=f"{min(years)}-{max(years)}", rows=count, url=DPE_LINES, source_checksum=None,
                     license="Licence Ouverte 2.0")

    with ThreadPoolExecutor(4) as pool:  # quatre lectures simultanées au plus chez l'ADEME
        list(pool.map(one, departements))


# --- Références : INSEE et SDES -------------------------------------------------------------------------

def _sheet(path: Path, name: str | None = None) -> Iterator[tuple[str, list[list]]]:
    from python_calamine import CalamineWorkbook

    book = CalamineWorkbook.from_path(path)
    for sheet in [name] if name else book.sheet_names:
        rows = book.get_sheet_by_name(sheet).to_python(skip_empty_area=False)
        yield sheet, [[None if cell == "" else cell for cell in row] for row in rows]


def _unzip(path: Path, suffix: str) -> Path:
    with zipfile.ZipFile(path) as book:
        (name,) = [n for n in book.namelist() if n.endswith(suffix)]
        target = path.with_name(Path(name).name)
        target.write_bytes(book.read(name))
    return target


def territory_rows(cog: Iterable[str], epci: list[list], ept: list[list], departements: list[str],
                   millesime: str) -> Iterator[list]:
    """Communes et, pour Paris, arrondissements municipaux : DVF et l'ADEME codent Paris par arrondissement.

    Les communes fusionnées suivent, avec leur code actuel : l'ADEME garde parfois l'ancien.
    """
    def groups(rows: list[list]) -> dict[str, tuple[str, str]]:
        return {str(r[0]): (str(r[2]), str(r[3])) for r in rows if str(r[2]).isdigit()}

    epcis, epts = groups(epci), groups(ept)
    book = list(csv.DictReader(cog))
    rows = [r for r in book if r["TYPECOM"] in ("COM", "ARM")]
    parents = {r["COMPARENT"] for r in rows if r["TYPECOM"] == "ARM"}
    current = {}
    for r in rows:
        if r["DEP"] in departements and r["COM"] not in parents:
            commune = r["COMPARENT"] or r["COM"]
            current[r["COM"]] = [r["DEP"], DEPARTEMENTS[r["DEP"]].nom, *epcis.get(commune, ("", "")),
                                 *epts.get(commune, ("", ""))]
            yield [millesime, r["COM"], r["COM"], r["LIBELLE"], r["TYPECOM"], *current[r["COM"]]]
    for r in book:
        # Une commune déléguée peut porter le code de sa commune nouvelle : celle-ci est déjà décrite.
        if r["TYPECOM"] in ("COMD", "COMA") and r["COM"] not in current and r["COMPARENT"] in current:
            yield [millesime, r["COM"], r["COMPARENT"], r["LIBELLE"], r["TYPECOM"], *current[r["COMPARENT"]]]


TERRITORY_COLUMNS = ["millesime", "code_commune", "code_actuel", "nom_commune", "type_territoire", "code_departement",
                     "nom_departement", "code_epci", "nom_epci", "code_ept", "nom_ept"]


def housing_rows(path: Path, departements: list[str], millesime: str) -> Iterator[list]:
    for prefix in ("COM", "ARM"):
        ((_, rows),) = _sheet(path, f"{prefix}_{millesime}")
        for row in rows[1:]:
            code = str(row[0])
            if code[:2] in departements and code != "75056":
                for name, value in zip(rows[0][2:], row[2:], strict=False):
                    if name and value is not None:
                        occupation, periode, type_logement = (str(name).split("\n") + ["", ""])[:3]
                        yield [millesime, code, occupation, periode, type_logement, value]


def sdes_rows(path: Path, millesime: str) -> Iterator[list]:
    """Classeur SDES -> une ligne par (tableau, dimension, modalité, classe), en milliers."""
    for sheet, rows in _sheet(path):
        classes, title, dimension = None, None, "Ensemble"
        for cells in rows:
            label = next((c for c in cells if isinstance(c, str) and c.strip()), None)
            numbers = [(i, c) for i, c in enumerate(cells) if isinstance(c, (int, float))]
            title = title or label
            if classes is None:
                if "A-B" in cells:
                    classes = {i: str(c).strip() for i, c in enumerate(cells) if c}
                continue
            if label and not numbers:
                dimension = label.strip()
            elif label:  # les lignes sans libellé sont des pourcentages dérivés
                for i, number in numbers:
                    if i in classes:
                        yield [millesime, sheet, title, dimension, label.strip(), classes[i], number]


def collect_reference(out: Path, archive: Path) -> None:
    """Territoires, parc de logements et estimations nationales. Ne télécharge que les millésimes absents.

    Toujours la région entière : élargir ensuite le périmètre du job ne demande pas de nouveau dépôt.
    """
    config, departements = sources(), list(DEPARTEMENTS)

    def store(name: str, header: list[str], build, urls: list[str], licence: str | None) -> None:
        millesime = config[name]["millesime"]
        target = out / name / f"{name}_idf_{millesime}.csv"
        if _done(out, target):
            print(f"{target.name} déjà déposé")
            return
        with tempfile.TemporaryDirectory() as tmp:
            originals = [_download(url, Path(tmp) / f"{name}_{millesime}_{i}") for i, url in enumerate(urls)]
            for original in originals:
                _put(original, archive / "reference" / name / original.name)
            local = Path(tmp) / target.name
            count = _write(local, header, build(originals, millesime))
            digest = " ".join(f"sha256:{_digest(o)}" for o in originals)
            _deposit(out, target, local, source_id=name, release_id=millesime, period=millesime, rows=count,
                     url=" ".join(urls), source_checksum=digest, license=licence)

    def territories(originals: list[Path], millesime: str) -> Iterator[list]:
        cog, epci, ept = originals
        ((_, epci_rows),) = _sheet(_unzip(epci, ".xlsx"), "Composition_communale")
        ((_, ept_rows),) = _sheet(_unzip(ept, ".xlsx"), "Composition_communale")
        with cog.open(encoding="utf-8-sig", newline="") as lines:
            yield from territory_rows(lines, epci_rows, ept_rows, departements, millesime)

    lov2 = "Licence Ouverte 2.0"  # insee.fr, mentions légales
    t, h, s = config["territoires"], config["logements"], config["sdes"]
    store("territoires", TERRITORY_COLUMNS, territories, [t["cog"], t["epci"], t["ept"]], lov2)
    store("logements", ["millesime", "code_commune", "occupation", "periode_construction", "type_logement",
                        "logements"],
          lambda o, m: housing_rows(_unzip(o[0], h["fichier"]), departements, m), [h["url"]], lov2)
    store("sdes", ["millesime", "tableau", "titre", "dimension", "modalite", "classe", "milliers_logements"],
          lambda o, m: sdes_rows(o[0], m), [s["url"]], None)  # licence du SDES à confirmer


def collect_documents(documents: Path, archive: Path) -> None:
    """Dépose les PDF relus dans le Volume lu par l'agent Genie, et en retire ceux qui ne sont plus listés."""
    wanted = sources()["documents"]
    documents.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        for name, spec in wanted.items():
            local = _download(spec["url"], Path(tmp) / name, {"type": "sha256", "value": spec["sha256"]})
            _put(local, archive / "documents" / f"{spec['sha256'][:12]}_{name}")
            _put(local, documents / name)
            print(f"{name}: {local.stat().st_size} octets")
    for path in documents.glob("*.pdf"):
        if path.name not in wanted:
            path.unlink()  # l'original reste dans l'archive
            print(f"{path.name}: retiré")


def document_pages(documents: Path) -> list[tuple[str, int, str, str]]:
    """(document, page, texte, url) de chaque page : l'agent Genie lit cette table, pas les PDF."""
    from pypdf import PdfReader

    rows = []
    for name, spec in sources()["documents"].items():
        texts = [" ".join((page.extract_text() or "").split()) for page in PdfReader(documents / name).pages]
        if not any(texts):
            raise ValueError(f"{name} : aucun texte lisible (PDF scanné ?)")
        rows += [(name, number, text, spec["url"]) for number, text in enumerate(texts, 1) if text]
    return rows


