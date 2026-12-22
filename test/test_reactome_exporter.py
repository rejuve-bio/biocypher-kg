"""Reactome reaction exporter: the export itself and how the downloader drives it.

No network and no Docker: the Neo4j driver, the registry lookups and the container
runner are replaced by fakes.
"""
import json
import sys
import types
from pathlib import Path

import pytest

from biocypher_dataset_downloader import reactome_exporter as rx
from biocypher_dataset_downloader import download_data as dd
from biocypher_dataset_downloader.download_manager import DownloadManager


# ---------------------------------------------------------------------------
# export_reactome_reactions with a fake neo4j driver
# ---------------------------------------------------------------------------

class _FakeResult(list):
    def single(self):
        return self[0] if self else None


class _FakeSession:
    def __init__(self, rows, version):
        self.rows, self.version = rows, version

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def run(self, query, **params):
        if query == rx.QUERY_DB_VERSION:
            return _FakeResult([{"props": self.version}])
        assert params == {"refDb": "UniProt"}
        return _FakeResult(self.rows)


@pytest.fixture
def fake_neo4j(monkeypatch):
    state = {"rows": [], "version": {"name": "reactome", "version": 99}, "auth": "unset"}

    class _Driver:
        def session(self):
            return _FakeSession(state["rows"], state["version"])

        def close(self):
            pass

    class _GraphDatabase:
        @staticmethod
        def driver(uri, auth=None):
            state["auth"] = auth
            return _Driver()

    monkeypatch.setitem(sys.modules, "neo4j", types.SimpleNamespace(GraphDatabase=_GraphDatabase))
    return state


def _row(p, r, name, acc, roles):
    return {"pathway_id": p, "reaction_id": r, "reaction_name": name,
            "uniprot_acc": acc, "role_in_reaction": roles}


def test_export_writes_rows_without_header(tmp_path, fake_neo4j):
    fake_neo4j["rows"] = [
        _row("R-DME-1", "R-DME-2", "A binds B", "Q9VXX1", ["input", "output"]),
        _row("R-DME-1", "R-DME-2", "A binds B", None, ["input"]),          # no accession: dropped
        _row("R-HSA-3", "R-HSA-4", "C, D form a complex", "P12345", ["catalyst"]),
    ]
    out = tmp_path / rx.OUTPUT_REL_PATH
    result = rx.export_reactome_reactions(out, "bolt://x")

    assert result["rows"] == 2 and result["db_version"] == 99
    assert out.read_text().splitlines() == [
        "R-DME-1\tR-DME-2\tA binds B\tQ9VXX1\t[input, output]",
        "R-HSA-3\tR-HSA-4\tC, D form a complex\tP12345\t[catalyst]",
    ]
    assert fake_neo4j["auth"] is None                       # the Reactome image has no auth
    assert not (out.parent / (out.name + ".partial")).exists()


def test_export_with_no_rows_keeps_the_old_file(tmp_path, fake_neo4j):
    out = tmp_path / rx.OUTPUT_REL_PATH
    out.parent.mkdir(parents=True)
    out.write_text("old\n")
    with pytest.raises(rx.ReactomeExportError):
        rx.export_reactome_reactions(out, "bolt://x")
    assert out.read_text() == "old\n"


def test_export_passes_credentials_only_when_given(tmp_path, fake_neo4j):
    fake_neo4j["rows"] = [_row("R-A", "R-B", "x", "P1", ["input"])]
    rx.export_reactome_reactions(tmp_path / "f.txt", "bolt://x", "neo4j", "secret")
    assert fake_neo4j["auth"] == ("neo4j", "secret")


# ---------------------------------------------------------------------------
# plan text
# ---------------------------------------------------------------------------

def test_describe_plan_shows_the_numbers(tmp_path):
    plan = rx.ExportPlan(output_file=tmp_path / "f.txt", reactome_release="99",
                         image=f"{rx.IMAGE_REPO}:Release99", image_found=True,
                         download_bytes=1_390_000_000, disk_bytes_estimate=3_600_000_000,
                         docker_cli=True, docker_running=True, docker_root="/var/lib/docker",
                         docker_free_bytes=17_000_000_000)
    text = rx.describe_plan(plan)
    assert "Current Reactome release : 99" in text
    assert "1.4 GB (compressed image)" in text
    assert "3.6 GB" in text and "17.0 GB" in text
    assert "pull 37 s, database start 22 s, export 67 s" in text


def test_describe_plan_warns_without_docker(tmp_path):
    text = rx.describe_plan(rx.ExportPlan(output_file=tmp_path / "f.txt"))
    assert "NOT FOUND" in text


def test_manual_commands_point_to_the_input_dir(tmp_path):
    plan = rx.ExportPlan(output_file=tmp_path / "f.txt", image=f"{rx.IMAGE_REPO}:Release99")
    text = rx.manual_commands(plan, Path("/data/dmel"))
    assert f"docker pull {rx.IMAGE_REPO}:Release99" in text
    assert "--release 99" in text
    assert "--memory 8g" in text
    assert "biocypher_dataset_downloader.reactome_exporter" in text and "--output-dir /data/dmel" in text
    assert "/data/dmel/reactome/reactome_reaction_exporter_All_species.txt" in text


# ---------------------------------------------------------------------------
# the question asked before downloading
# ---------------------------------------------------------------------------

CONFIG = {
    "name": "x",
    "reactome": {"name": "Reactome", "url": ["https://example.org/a.txt"],
                 "reaction_exporter": {"output": rx.OUTPUT_REL_PATH}},
    "uniprot": {"name": "UniProt", "url": ["https://example.org/b.txt"]},
}


@pytest.fixture
def fake_plan(monkeypatch, tmp_path):
    calls = []

    def _plan(output_file, session=None, container_memory=rx.DEFAULT_CONTAINER_MEMORY):
        calls.append(Path(output_file))
        return rx.ExportPlan(output_file=Path(output_file), reactome_release="99")

    monkeypatch.setattr(rx, "plan_export", _plan)
    return calls


def test_no_question_when_reactome_is_not_selected(fake_plan, tmp_path):
    assert dd._choose_reaction_export_mode(CONFIG, ["uniprot"], tmp_path, "ask") == "skip"
    assert fake_plan == []


def test_mode_given_on_the_command_line(fake_plan, tmp_path):
    assert dd._choose_reaction_export_mode(CONFIG, ["reactome"], tmp_path, "manual") == "manual"
    assert fake_plan == [tmp_path / rx.OUTPUT_REL_PATH]


def test_no_terminal_means_auto(fake_plan, tmp_path, monkeypatch):
    monkeypatch.setattr(dd.sys.stdin, "isatty", lambda: False, raising=False)
    assert dd._choose_reaction_export_mode(CONFIG, ["reactome", "uniprot"], tmp_path, "ask") == "auto"


# ---------------------------------------------------------------------------
# DownloadManager hook and manifest
# ---------------------------------------------------------------------------

def _manager(tmp_path, mode):
    cfg = tmp_path / "cfg.yaml"
    cfg.write_text(json.dumps(CONFIG))  # JSON is valid YAML
    return DownloadManager(str(cfg), tmp_path / "in", sample_fraction=0, reaction_export_mode=mode)


def test_skip_mode_does_not_look_anything_up(tmp_path, fake_plan):
    m = _manager(tmp_path, "skip")
    assert m._apply_reaction_exporter(CONFIG["reactome"], "reactome") == []
    assert fake_plan == []


def test_auto_failure_is_reported_not_raised(tmp_path, fake_plan, monkeypatch):
    def _boom(plan, keep_image=False):
        raise rx.ReactomeExportError("docker is not installed")

    monkeypatch.setattr(rx, "run_auto_export", _boom)
    failed = _manager(tmp_path, "auto")._apply_reaction_exporter(CONFIG["reactome"], "reactome")
    assert failed == ["reactome_reaction_exporter_All_species.txt (reaction exporter: docker is not installed)"]


def test_up_to_date_file_is_kept(tmp_path, monkeypatch):
    m = _manager(tmp_path, "auto")
    monkeypatch.setattr(rx, "plan_export", lambda out, session=None: rx.ExportPlan(
        output_file=out, reactome_release="99", up_to_date=True))
    monkeypatch.setattr(rx, "run_auto_export", lambda *a, **k: pytest.fail("must not export"))
    assert m._apply_reaction_exporter(CONFIG["reactome"], "reactome") == []


def test_manifest_records_the_export_info(tmp_path):
    m = _manager(tmp_path, "skip")
    out = m.output_dir / rx.OUTPUT_REL_PATH
    out.parent.mkdir(parents=True)
    out.write_text("R-A\tR-B\tx\tP1\t[input]\n")
    rx.write_export_info(out, {"reactome_release": "99", "rows": 1})
    assert m._reaction_exporter_manifest(CONFIG["reactome"]) == {
        "reaction_exporter": {"reactome_release": "99", "rows": 1}}
    assert m._reaction_exporter_manifest(CONFIG["uniprot"]) == {}


def test_plan_marks_a_current_file_up_to_date(tmp_path, monkeypatch):
    out = tmp_path / rx.OUTPUT_REL_PATH
    out.parent.mkdir(parents=True)
    out.write_text("x\n")
    rx.write_export_info(out, {"reactome_release": "99"})
    monkeypatch.setattr(rx, "current_reactome_release", lambda session=None: "99")
    monkeypatch.setattr(rx, "_registry_manifest", lambda tag, session=None: {
        "layers": [{"size": 1000}], "_created": "2026-12-17T20:25:48Z"})
    monkeypatch.setattr(rx.shutil, "which", lambda name: None)
    plan = rx.plan_export(out)
    assert plan.up_to_date and plan.image == f"{rx.IMAGE_REPO}:Release99"
    assert plan.download_bytes == 1000 and not plan.docker_cli


def test_plan_falls_back_to_latest_when_the_release_image_is_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(rx, "current_reactome_release", lambda session=None: "100")
    monkeypatch.setattr(rx, "_registry_manifest", lambda tag, session=None: None if tag == "Release100"
                        else {"layers": [{"size": 5}], "_created": None})
    monkeypatch.setattr(rx.shutil, "which", lambda name: None)
    plan = rx.plan_export(tmp_path / "f.txt")
    assert plan.image == f"{rx.IMAGE_REPO}:latest"
    assert any("not published yet" in n for n in plan.notes)


def test_download_data_keeps_a_single_command():
    """make download calls `python -m ...download_data --output-dir ...` with no subcommand
    name; a second typer command would turn that into an error."""
    assert len(dd.app.registered_commands) == 1


def test_cli_writes_file_and_info(tmp_path, fake_neo4j, monkeypatch):
    fake_neo4j["rows"] = [_row("R-A", "R-B", "x", "P1", ["input"])]
    monkeypatch.setattr(rx, "current_reactome_release", lambda session=None: "99")
    assert rx.main(["--output-dir", str(tmp_path), "--neo4j-uri", "bolt://x"]) == 0
    out = tmp_path / rx.OUTPUT_REL_PATH
    assert out.read_text() == "R-A\tR-B\tx\tP1\t[input]\n"
    info = rx.read_export_info(out)
    assert info["reactome_release"] == "99" and info["mode"] == "manual" and info["rows"] == 1


def test_release_from_image_tag():
    assert rx.release_from_image(f"{rx.IMAGE_REPO}:Release99") == "99"
    assert rx.release_from_image(f"{rx.IMAGE_REPO}:latest") is None
    assert rx.release_from_image(None) is None


def test_database_without_release_number(tmp_path, fake_neo4j):
    """Release99 answered 'release None': the export still works, db_version is None."""
    fake_neo4j["version"] = None
    fake_neo4j["rows"] = [_row("R-A", "R-B", "x", "P1", ["input"])]
    assert rx.export_reactome_reactions(tmp_path / "f.txt", "bolt://x")["db_version"] is None


def test_cli_release_option_when_the_database_has_none(tmp_path, fake_neo4j, monkeypatch):
    fake_neo4j["version"] = None
    fake_neo4j["rows"] = [_row("R-A", "R-B", "x", "P1", ["input"])]
    monkeypatch.setattr(rx, "current_reactome_release", lambda session=None: "99")
    assert rx.main(["--output-dir", str(tmp_path), "--neo4j-uri", "bolt://x", "--release", "99"]) == 0
    assert rx.read_export_info(tmp_path / rx.OUTPUT_REL_PATH)["reactome_release"] == "99"


def test_auto_records_the_release_from_the_image_tag(tmp_path, fake_neo4j, monkeypatch):
    fake_neo4j["version"] = None
    fake_neo4j["rows"] = [_row("R-A", "R-B", "x", "P1", ["input"])]
    calls = []
    monkeypatch.setattr(rx, "_docker", lambda *a, **k: calls.append(a) or types.SimpleNamespace(
        stdout="true", stderr="", returncode=0))
    monkeypatch.setattr(rx, "_wait_for_bolt", lambda uri, name, timeout: None)
    plan = rx.ExportPlan(output_file=tmp_path / rx.OUTPUT_REL_PATH, reactome_release="99",
                         image=f"{rx.IMAGE_REPO}:Release99", docker_cli=True, docker_running=True,
                         image_present_locally=True)
    info = rx.run_auto_export(plan)
    assert info["reactome_release"] == "99" and info["reactome_release_from"] == "image tag"
    assert info["pull_seconds"] is None                   # image was already there: no pull
    assert any(a[0] == "rm" for a in calls)               # container always removed
    assert not any(a[0] == "rmi" for a in calls)          # image was there before: kept
    assert rx.read_export_info(plan.output_file)["reactome_release"] == "99"


def test_query_uses_generic_case():
    assert "CASE pe WHEN NULL" not in rx.QUERY_IDS
    assert rx.QUERY_IDS.count("CASE WHEN pe IS NULL") == 5


def test_choice_text_without_a_copy(tmp_path):
    text = rx.choice_text(rx.ExportPlan(output_file=tmp_path / "f.txt"))
    assert "other Reactome files are downloaded either way" in text
    assert "there is no copy in the folder" in text


def test_choice_text_with_a_hand_placed_copy(tmp_path):
    out = tmp_path / "f.txt"
    out.write_text("R-A\tR-B\tx\tP1\t[input]\n")
    plan = rx.ExportPlan(output_file=out)
    assert "release unknown: not built by this exporter" in rx.existing_file_summary(plan)
    assert "the copy already in the folder (\"Existing file\" above) is kept and used" in rx.choice_text(plan)
    assert "Existing file            : present" in rx.describe_plan(plan)


def test_existing_copy_built_by_the_exporter(tmp_path):
    out = tmp_path / "f.txt"
    out.write_text("x\n")
    plan = rx.ExportPlan(output_file=out, last_info={"reactome_release": "98",
                                                     "exported_at": "2026-09-01T10:00:00"})
    assert rx.existing_file_summary(plan).startswith("release 98, built 2026-09-01")
