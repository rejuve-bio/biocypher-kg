"""A host that does not answer is waited for once per run, not once per file."""
import requests
import yaml

from biocypher_dataset_downloader.download_manager import DownloadManager

BASE = "http://enh.example/data"


def _manager(tmp_path, sources):
    cfg = tmp_path / "cfg.yaml"
    cfg.write_text(yaml.safe_dump(sources))
    out = tmp_path / "out"
    out.mkdir()
    return DownloadManager(str(cfg), str(out), sample_fraction=0)


class _DeadHost:
    """Stands in for both sessions: every request times out on connect."""

    def __init__(self):
        self.calls = 0

    def head(self, url, **kw):
        self.calls += 1
        raise requests.ConnectTimeout(f"connect to {url} timed out")

    def get(self, url, **kw):
        self.calls += 1
        raise requests.ConnectTimeout(f"connect to {url} timed out")


def _enhancer_atlas(tissues):
    return {"enhancer_atlas": {
        "name": "EnhancerAtlas", "extract": False,
        "bed_url": f"{BASE}/download/species_enh_bed.tar.gz",
        "tissue_bed_url": f"{BASE}/download/enhancer.tar.tgz",
        "ep_base_url": f"{BASE}/AllEPs/hs",
        "tissues": tissues,
    }}


def test_existing_files_are_kept_after_one_failed_check(tmp_path):
    tissues = ["A375", "A549", "BJ"]
    mgr = _manager(tmp_path, _enhancer_atlas(tissues))
    src = mgr.output_dir / "enhancer_atlas"
    (src / "enhancer_gene").mkdir(parents=True)
    (src / "bed").mkdir()
    (src / "hs.bed.gz").write_bytes(b"x")
    (src / "bed" / "A375.bed").write_text("chr1\t1\t2\n")
    for t in tissues:
        (src / "enhancer_gene" / f"{t}_EP.txt").write_text("x\n")
    dead = _DeadHost()
    mgr.session = mgr._probe_session = dead

    downloaded, skipped, failed, _ = mgr._handle_enhancer_atlas(
        mgr.config["enhancer_atlas"], "enhancer_atlas")

    assert dead.calls == 1
    assert (downloaded, failed) == (0, [])
    assert skipped == 1 + len(tissues) + 1


def test_nothing_else_is_fetched_when_the_bed_tarball_fails(tmp_path):
    mgr = _manager(tmp_path, _enhancer_atlas(["A375", "A549"]))
    dead = _DeadHost()
    mgr.session = mgr._probe_session = dead

    downloaded, skipped, failed, _ = mgr._handle_enhancer_atlas(
        mgr.config["enhancer_atlas"], "enhancer_atlas")

    assert dead.calls == 1            # the HEAD; the GET never leaves
    assert (downloaded, skipped) == (0, 0)
    assert failed == ["species_enh_bed.tar.gz"]
    assert not any((mgr.output_dir / "enhancer_atlas" / "enhancer_gene").iterdir())


class _Answers:
    """HEAD always answers `status` with a Content-Length of `length`."""

    def __init__(self, status, length):
        self.status, self.length, self.calls = status, length, 0

    def head(self, url, **kw):
        self.calls += 1
        r = requests.Response()
        r.status_code = self.status
        r.headers["content-length"] = str(self.length)
        return r


def test_a_gzipped_copy_is_not_compared_with_the_remote_uncompressed_size(tmp_path):
    mgr = _manager(tmp_path, {})
    local = tmp_path / "TFLink_x.tsv.gz"
    local.write_bytes(b"gzipped bytes")
    server = _Answers(200, 10_000_000)
    mgr._probe_session = server

    assert mgr._already_downloaded(local, "http://x/TFLink_x.tsv", same_bytes=False)
    assert server.calls == 0


def test_an_error_status_on_head_keeps_the_local_copy(tmp_path):
    mgr = _manager(tmp_path, {})
    local = tmp_path / "file.tsv"
    local.write_bytes(b"data")
    mgr._probe_session = _Answers(436, 345)   # error page, not the file

    assert mgr._already_downloaded(local, "http://x/file.tsv")
