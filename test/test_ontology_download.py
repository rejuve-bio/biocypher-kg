"""Large ontologies are downloaded whole, resuming after dropped connections."""
import pytest
import requests

from biocypher_metta.adapters.ontologies_adapter import (
    OntologyDownloadError, download_ontology_file,
)

BODY = b"<?xml version='1.0'?><rdf:RDF>" + b"x" * 5000 + b"</rdf:RDF>"


class _Resp:
    def __init__(self, status, headers, chunks, drop_after=None):
        self.status_code = status
        self.headers = headers
        self._chunks = chunks
        self._drop_after = drop_after

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def iter_content(self, chunk_size):
        sent = 0
        for c in self._chunks:
            if self._drop_after is not None and sent >= self._drop_after:
                raise requests.exceptions.ChunkedEncodingError("Connection broken: IncompleteRead")
            yield c
            sent += len(c)


class _FlakyServer:
    """Serves BODY in 1000-byte chunks, dropping the connection after `drop` bytes
    on each of the first `failures` requests. Honours Range unless told not to."""

    def __init__(self, failures, drop=1500, ranges=True):
        self.failures = failures
        self.drop = drop
        self.ranges = ranges
        self.requests = []

    def get(self, url, headers=None, **kw):
        headers = headers or {}
        self.requests.append(headers.get("Range"))
        start = 0
        status, out = 200, {"Content-Length": str(len(BODY))}
        if self.ranges and "Range" in headers:
            start = int(headers["Range"].split("=")[1].rstrip("-"))
            status = 206
            out = {"Content-Length": str(len(BODY) - start),
                   "Content-Range": f"bytes {start}-{len(BODY) - 1}/{len(BODY)}"}
        body = BODY[start:]
        chunks = [body[i:i + 1000] for i in range(0, len(body), 1000)]
        drop = self.drop if self.failures > 0 else None
        self.failures -= 1
        return _Resp(status, out, chunks, drop)


def test_a_dropped_connection_is_resumed_and_the_file_is_whole(tmp_path):
    server = _FlakyServer(failures=2)
    dest = tmp_path / "chebi.owl"

    size = download_ontology_file("http://x/chebi.owl", str(dest), session=server,
                                  sleep=lambda s: None)

    assert dest.read_bytes() == BODY and size == len(BODY)
    assert server.requests == [None, "bytes=2000-", "bytes=4000-"]
    assert not (tmp_path / "chebi.owl.part").exists()


def test_a_server_without_range_support_restarts_from_zero(tmp_path):
    server = _FlakyServer(failures=1, ranges=False)
    dest = tmp_path / "chebi.owl"

    download_ontology_file("http://x/chebi.owl", str(dest), session=server, sleep=lambda s: None)

    assert dest.read_bytes() == BODY


def test_a_file_that_never_completes_is_an_error_not_a_truncated_ontology(tmp_path):
    server = _FlakyServer(failures=99, drop=0)
    dest = tmp_path / "chebi.owl"

    with pytest.raises(OntologyDownloadError):
        download_ontology_file("http://x/chebi.owl", str(dest), max_attempts=3,
                               session=server, sleep=lambda s: None)

    assert not dest.exists()
    assert not (tmp_path / "chebi.owl.part").exists()
