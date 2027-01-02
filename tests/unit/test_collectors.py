import gzip
import hashlib
import io
import json

import pytest

from habitat360 import collectors

HEADER = [*collectors.DVF_COLUMNS, "id_parcelle", "adresse_nom_voie"]


def dvf_gz(*departements):
    lines = [",".join(HEADER)]
    for dep in departements:
        row = ["x"] * len(collectors.DVF_COLUMNS) + [f"{dep}0280000A0001", "RUE SECRETE"]
        row[HEADER.index("code_departement")] = dep
        lines.append(",".join(row))
    return gzip.compress("\n".join(lines).encode())


@pytest.fixture
def web(monkeypatch):
    """Site factice : deux années publiées à des dates différentes et le fichier unique à ignorer."""
    body = dvf_gz("94", "75", "13")
    def resource(title, day):
        return {"title": title, "last_modified": f"{day}T00:00", "url": title,
                "checksum": {"type": "sha1", "value": hashlib.sha1(body).hexdigest()}}
    site = {"calls": [], "resources": [
        resource("DVF 2025", "2026-10-20"), resource("DVF 2026 (1er semestre)", "2026-10-21"),
        resource("DVF juillet 2021 - juin 2026 - fichier unique", "2026-10-22")]}

    def fake(url):
        site["calls"].append(url)
        return io.BytesIO(json.dumps({"license": "lov2", "resources": site["resources"]}).encode()
                          if url == collectors.DVF_API else body)
    monkeypatch.setattr(collectors, "_open", fake)
    return site


def collect(tmp_path, deps=("75", "94")):
    collectors.collect_dvf(tmp_path / "out", tmp_path / "archive", [2025, 2026], list(deps))
    return {p.name for p in (tmp_path / "out" / "dvf").glob("*.csv")}


def test_dvf_shares_one_snapshot_archives_the_original_and_drops_addresses(web, tmp_path):
    assert collect(tmp_path) == {f"dvf_{d}_{y}_2026-10-21.csv" for d in ("75", "94") for y in (2025, 2026)}
    content = (tmp_path / "out/dvf/dvf_94_2025_2026-10-21.csv").read_text()
    assert "RUE SECRETE" not in content and "940280000A0001" not in content
    assert (tmp_path / "archive/dvf/2026-10-21/dvf_2025_2026-10-21.csv.gz").read_bytes() == dvf_gz("94", "75", "13")
    record = json.loads((tmp_path / "out/_manifests/dvf_94_2025_2026-10-21.json").read_text())
    assert record["rows"] == 1 and record["sha256"] == collectors._digest(
        tmp_path / "out/dvf/dvf_94_2025_2026-10-21.csv")


def test_dvf_is_not_downloaded_twice_but_an_interrupted_deposit_is_redone(web, tmp_path):
    collect(tmp_path)
    web["calls"].clear()
    collect(tmp_path)
    assert web["calls"] == [collectors.DVF_API]
    (tmp_path / "out/_manifests/dvf_94_2025_2026-10-21.json").unlink()
    collect(tmp_path)
    assert web["calls"].count("DVF 2025") == 1 and web["calls"].count("DVF 2026 (1er semestre)") == 0


def test_dvf_rejects_a_corrupted_file_and_a_missing_department(web, tmp_path):
    with pytest.raises(ValueError, match="95"):
        collect(tmp_path, ("94", "95"))
    web["resources"][0]["checksum"]["value"] = "0" * 40
    with pytest.raises(ValueError, match="empreinte"):
        collect(tmp_path)
    assert not (tmp_path / "out").exists()


def test_dpe_collection_follows_pages_and_rejects_a_partial_result(monkeypatch, tmp_path):
    pages = {"1": {"total": 2, "results": [{"numero_dpe": "A"}], "next": "2"},
             "2": {"results": [{"numero_dpe": "B"}]}}
    monkeypatch.setattr(collectors, "_open",
                        lambda url: io.BytesIO(json.dumps(pages.get(url, pages["1"])).encode()))
    assert [r[1] for r in collectors.dpe_rows([2024, 2025], "94", "s")] == ["A", "B"]
    pages["1"]["total"] = 3
    with pytest.raises(ValueError, match="incomplète"):
        collectors.collect_dpe(tmp_path, [2024], ["94"], "2027-01-01")
    assert not list(tmp_path.rglob("*.csv"))


def test_paris_is_described_by_district_and_linked_to_its_groupings():
    cog = ["TYPECOM,COM,DEP,LIBELLE,COMPARENT", "COM,75056,75,Paris,", "ARM,75101,75,Paris 1er,75056",
           "COM,94028,94,Créteil,", "COM,13055,13,Marseille,", "COMD,94999,94,Ancienne,94028"]
    epci = [["CODGEO", "LIBGEO", "EPCI", "LIBEPCI"], ["75056", "Paris", "200054781", "MGP"],
            ["94028", "Créteil", "200054781", "MGP"]]
    ept = [["75056", "Paris", "ZZZZZZZZZ", "Sans objet"], ["94028", "Créteil", "200058006", "GPSEA"]]
    rows = list(collectors.territory_rows(cog, epci, ept, ["75", "94"], "2026"))
    assert [(r[1], r[2], r[4], r[8], r[10]) for r in rows] == [
        ("75101", "75101", "ARM", "MGP", ""), ("94028", "94028", "COM", "MGP", "GPSEA"),
        ("94999", "94028", "COMD", "MGP", "GPSEA")]


def test_documents_are_pinned_and_removed_when_no_longer_listed(monkeypatch, tmp_path):
    spec = {"n.pdf": {"url": "u", "sha256": hashlib.sha256(b"%PDF").hexdigest()}}
    monkeypatch.setattr(collectors, "sources", lambda: {"documents": spec})
    monkeypatch.setattr(collectors, "_open", lambda url: io.BytesIO(b"%PDF"))
    docs = tmp_path / "docs"
    docs.mkdir()
    (docs / "ancien.pdf").write_bytes(b"x")
    collectors.collect_documents(docs, tmp_path / "archive")
    assert [p.name for p in docs.iterdir()] == ["n.pdf"]
    monkeypatch.setattr(collectors, "_open", lambda url: io.BytesIO(b"%PDF nouvelle version"))
    with pytest.raises(ValueError, match="empreinte"):
        collectors.collect_documents(docs, tmp_path / "archive")
    assert (docs / "n.pdf").read_bytes() == b"%PDF"


def _pdf(*texts):
    """Petit PDF valide : une page par texte."""
    kids = " ".join(f"{3 + 2 * i} 0 R" for i in range(len(texts)))
    objects = ["<</Type/Catalog/Pages 2 0 R>>", f"<</Type/Pages/Count {len(texts)}/Kids[{kids}]>>"]
    for i, text in enumerate(texts):
        stream = f"BT /F1 12 Tf 20 100 Td ({text}) Tj ET" if text else ""
        font = "<</Font<</F1<</Type/Font/Subtype/Type1/BaseFont/Helvetica>>>>>>"
        objects += [f"<</Type/Page/Parent 2 0 R/MediaBox[0 0 300 200]/Contents {4 + 2 * i} 0 R/Resources{font}>>",
                    f"<</Length {len(stream)}>>stream\n{stream}\nendstream"]
    body, offsets = b"%PDF-1.4\n", []
    for number, content in enumerate(objects, 1):
        offsets.append(len(body))
        body += f"{number} 0 obj{content}endobj\n".encode()
    table = "".join(f"{o:010d} 00000 n \n" for o in offsets)
    return body + (f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n{table}"
                   f"trailer<</Size {len(objects) + 1}/Root 1 0 R>>\nstartxref\n{len(body)}\n%%EOF").encode()


def test_each_page_of_a_document_keeps_its_number(monkeypatch, tmp_path):
    monkeypatch.setattr(collectors, "sources", lambda: {"documents": {"n.pdf": {"url": "u"}}})
    (tmp_path / "n.pdf").write_bytes(_pdf("premiere page", "", "derniere page"))
    assert collectors.document_pages(tmp_path) == [("n.pdf", 1, "premiere page", "u"), ("n.pdf", 3, "derniere page", "u")]
    (tmp_path / "n.pdf").write_bytes(_pdf(""))
    with pytest.raises(ValueError, match="aucun texte"):
        collectors.document_pages(tmp_path)
