"""Build reactome/reactome_reaction_exporter_All_species.txt from the Reactome graph database.

Reactome publishes the reaction exporter for human only (reactome_reaction_exporter.txt).
The all-species file the reaction adapters read is not a public download, so it is
built here by querying the Reactome graph database, which Reactome ships as a Docker
image (public.ecr.aws/reactome/graphdb, one tag per release: Release99, ...).

Three ways to run it, chosen by the downloader (see download_data.py):

* auto: pull the image of the current release, start a container with capped memory,
  export, then remove the container (and the image, unless asked to keep it).
* manual: print the commands; the user starts the container and runs this module:
      python -m biocypher_dataset_downloader.reactome_exporter --output-dir <input dir>
* skip: do nothing.

The output has no header row, like the file Reactome made for us (release 95): the
adapters and scripts/generate_connected_sample.py read every line as data. Next to it,
<output>.export_info.json records the Reactome release of the database, the image, the
row count and how long the export took; the downloader uses it to skip a rebuild when
the file already matches the current release, and to show the last measured times.
"""
from __future__ import annotations

import csv
import json
import logging
import os
import re
import shutil
import socket
import subprocess
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

OUTPUT_REL_PATH = "reactome/reactome_reaction_exporter_All_species.txt"
INFO_SUFFIX = ".export_info.json"

IMAGE_REPO = "public.ecr.aws/reactome/graphdb"
REGISTRY_API = "https://public.ecr.aws/v2/reactome/graphdb"
REGISTRY_TOKEN_URL = "https://public.ecr.aws/token/"
CONTENT_SERVICE_VERSION_URL = "https://reactome.org/ContentService/data/database/version"

# Memory caps for the container. Without them Neo4j sizes its heap and page cache from
# the host's RAM, which can take most of a workstation's memory. The Release99 store is
# 3.5 GB, so a 4 GB page cache holds all of it; the heap holds the sorted result rows.
DEFAULT_CONTAINER_MEMORY = "8g"
DEFAULT_HEAP = "3G"
DEFAULT_PAGECACHE = "4G"
DEFAULT_STARTUP_TIMEOUT = 900  # seconds

# Disk the pulled image takes, as a multiple of its compressed (download) size.
# Measured on Release99 (22 December 2026): 1.39 GB download, 4.61 GB unpacked
# (3.51 GB of it is the loaded database, 0.51 GB the dump it was loaded from).
IMAGE_DISK_RATIO = 3.3
IMAGE_DISK_RATIO_NOTE = "ratio measured on Release99: 1.39 GB -> 4.61 GB"

# The query is adapted from Reactome's SequenceExporter, without its species filter.
# `CASE WHEN pe IS NULL` replaces SequenceExporter's `CASE pe WHEN NULL`, which Neo4j 4.4
# flags as deprecated (it stops matching in 5.0); on 4.4 both give the same rows.
QUERY_IDS = """
MATCH (rle:ReactionLikeEvent)
OPTIONAL MATCH (rle)-[:input|hasComponent|hasMember|hasCandidate|proteinMarker|RNAMarker*]->(pe:PhysicalEntity),
               (pe)-[:referenceEntity]->(re:ReferenceEntity)-[:referenceDatabase]->(rd:ReferenceDatabase{displayName:$refDb})
WITH rle, COLLECT(DISTINCT CASE WHEN pe IS NULL THEN NULL ELSE {uniprot: re.identifier, type:'input'} END) AS ps_input
OPTIONAL MATCH (rle)-[:output|hasComponent|hasMember|hasCandidate|proteinMarker|RNAMarker*]->(pe:PhysicalEntity),
               (pe)-[:referenceEntity]->(re:ReferenceEntity)-[:referenceDatabase]->(rd:ReferenceDatabase{displayName:$refDb})
WITH rle, ps_input, COLLECT(DISTINCT CASE WHEN pe IS NULL THEN NULL ELSE {uniprot: re.identifier, type:'output'} END) AS ps_output
OPTIONAL MATCH (rle)-[:catalystActivity|physicalEntity|hasComponent|hasMember|hasCandidate|proteinMarker|RNAMarker*]->(pe:PhysicalEntity),
               (pe)-[:referenceEntity]->(re:ReferenceEntity)-[:referenceDatabase]->(rd:ReferenceDatabase{displayName:$refDb})
WITH rle, ps_input, ps_output, COLLECT(DISTINCT CASE WHEN pe IS NULL THEN NULL ELSE {uniprot: re.identifier, type:'catalyst'} END) AS ps_catalyst
OPTIONAL MATCH (rle)-[:regulatedBy]->(:NegativeRegulation)-[:regulator|hasComponent|hasMember|hasCandidate|proteinMarker|RNAMarker*]->(pe:PhysicalEntity),
               (pe)-[:referenceEntity]->(re:ReferenceEntity)-[:referenceDatabase]->(rd:ReferenceDatabase{displayName:$refDb})
WITH rle, ps_input, ps_output, ps_catalyst, COLLECT(DISTINCT CASE WHEN pe IS NULL THEN NULL ELSE {uniprot: re.identifier, type:'negative'} END) AS ps_negative
OPTIONAL MATCH (rle)-[:regulatedBy]->(:PositiveRegulation)-[:regulator|hasComponent|hasMember|hasCandidate|proteinMarker|RNAMarker*]->(pe:PhysicalEntity),
               (pe)-[:referenceEntity]->(re:ReferenceEntity)-[:referenceDatabase]->(rd:ReferenceDatabase{displayName:$refDb})
WITH rle, ps_input, ps_output, ps_catalyst, ps_negative, COLLECT(DISTINCT CASE WHEN pe IS NULL THEN NULL ELSE {uniprot: re.identifier, type:'positive'} END) AS ps_positive
WITH rle, ps_input + ps_output + ps_catalyst + ps_negative + ps_positive AS ps
MATCH path=(p:Pathway)-[:hasEvent]->(rle)
UNWIND ps AS part
WITH p, rle, part
WHERE part IS NOT NULL
RETURN p.stId AS pathway_id, rle.stId AS reaction_id, rle.displayName as reaction_name, part.uniprot as uniprot_acc, collect(part.type) as role_in_reaction
ORDER BY pathway_id, reaction_id, uniprot_acc
"""

QUERY_DB_VERSION = "MATCH (d:DBInfo) RETURN properties(d) AS props LIMIT 1"
_VERSION_KEYS = ("version", "releaseNumber", "release", "dbVersion")


def _release_from_props(props: dict | None):
    for key in _VERSION_KEYS:
        if props and props.get(key) not in (None, ""):
            return props[key]
    return None


def release_from_image(image: str | None) -> str | None:
    """'public.ecr.aws/reactome/graphdb:Release99' -> '99'; None for 'latest' or no image."""
    m = re.search(r":Release(\d+)$", image or "")
    return m.group(1) if m else None


class ReactomeExportError(RuntimeError):
    pass


# ---------------------------------------------------------------------------
# The export itself (any running Reactome graph database)
# ---------------------------------------------------------------------------

def export_reactome_reactions(output_file: Path, neo4j_uri: str, neo4j_user: str | None = None,
                              neo4j_password: str | None = None, ref_db: str = "UniProt") -> dict:
    """Query a running Reactome graph database and write the all-species reaction file.

    The file is written to a temporary name and renamed at the end, so an interrupted
    export never leaves a partial file under the real name. No header row (see module
    docstring). Returns {'rows', 'db_version', 'seconds'}. The Reactome image runs
    without authentication; pass a user and password only for a database that has it.
    """
    from neo4j import GraphDatabase

    output_file = Path(output_file)
    output_file.parent.mkdir(parents=True, exist_ok=True)
    tmp = output_file.with_name(output_file.name + ".partial")
    auth = (neo4j_user, neo4j_password) if neo4j_user and neo4j_password else None

    logger.info(f"Reactome export: connecting to {neo4j_uri} ...")
    started = time.monotonic()
    driver = GraphDatabase.driver(neo4j_uri, auth=auth)
    try:
        with driver.session() as session:
            rec = session.run(QUERY_DB_VERSION).single()
            props = rec["props"] if rec else None
            db_version = _release_from_props(props)
            if db_version is None:
                logger.info(f"Reactome export: no release number in the database (DBInfo: {props})")
            else:
                logger.info(f"Reactome export: database release {db_version}")
            logger.info("Reactome export: running the query ...")
            rows = 0
            with open(tmp, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f, delimiter="\t", lineterminator="\n")
                for record in session.run(QUERY_IDS, refDb=ref_db):
                    uniprot_acc = record["uniprot_acc"]
                    if not uniprot_acc:
                        continue
                    roles = ", ".join(record["role_in_reaction"] or [])
                    writer.writerow([record["pathway_id"], record["reaction_id"],
                                     record["reaction_name"], uniprot_acc, f"[{roles}]"])
                    rows += 1
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    finally:
        driver.close()

    if rows == 0:
        tmp.unlink(missing_ok=True)
        raise ReactomeExportError("the query returned no rows; the output file was not written")
    os.replace(tmp, output_file)
    seconds = round(time.monotonic() - started, 1)
    logger.info(f"Reactome export: {rows:,} rows written to {output_file} in {seconds:.0f} s")
    return {"rows": rows, "db_version": db_version, "seconds": seconds}


def read_export_info(output_file: Path) -> dict | None:
    path = Path(str(output_file) + INFO_SUFFIX)
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def write_export_info(output_file: Path, info: dict) -> None:
    Path(str(output_file) + INFO_SUFFIX).write_text(json.dumps(info, indent=2) + "\n")


# ---------------------------------------------------------------------------
# What a run would cost: looked up live, nothing is downloaded
# ---------------------------------------------------------------------------

@dataclass
class ExportPlan:
    output_file: Path
    reactome_release: str | None = None      # current release, from the Content Service
    image: str | None = None                 # repo:tag to use
    image_found: bool = False
    download_bytes: int | None = None        # compressed image size (registry manifest)
    disk_bytes_estimate: int | None = None
    image_created: str | None = None
    docker_cli: bool = False
    docker_running: bool = False
    docker_root: str | None = None
    docker_free_bytes: int | None = None
    image_present_locally: bool = False
    up_to_date: bool = False                 # output exists and matches the current release
    last_info: dict | None = None
    container_memory: str = DEFAULT_CONTAINER_MEMORY
    notes: list[str] = field(default_factory=list)


def current_reactome_release(session: requests.Session | None = None, timeout: int = 20) -> str | None:
    s = session or requests
    try:
        r = s.get(CONTENT_SERVICE_VERSION_URL, timeout=timeout)
        r.raise_for_status()
        return r.text.strip() or None
    except Exception as e:
        logger.warning(f"Could not read the current Reactome release ({CONTENT_SERVICE_VERSION_URL}): {e}")
        return None


def _registry_manifest(tag: str, session: requests.Session | None = None, timeout: int = 20) -> dict | None:
    s = session or requests
    token = s.get(REGISTRY_TOKEN_URL, timeout=timeout).json()["token"]
    headers = {"Authorization": f"Bearer {token}",
               "Accept": "application/vnd.docker.distribution.manifest.v2+json, "
                         "application/vnd.oci.image.manifest.v1+json"}
    r = s.get(f"{REGISTRY_API}/manifests/{tag}", headers=headers, timeout=timeout)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    manifest = r.json()
    try:
        cfg = s.get(f"{REGISTRY_API}/blobs/{manifest['config']['digest']}", headers=headers,
                    timeout=timeout).json()
        manifest["_created"] = cfg.get("created")
    except Exception:
        manifest["_created"] = None
    return manifest


def _docker(*args: str, timeout: int | None = 60, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout, check=check)


def plan_export(output_file: Path, session: requests.Session | None = None,
                container_memory: str = DEFAULT_CONTAINER_MEMORY) -> ExportPlan:
    """Collect what the user needs to decide: release, image size, disk, Docker state."""
    plan = ExportPlan(output_file=Path(output_file), container_memory=container_memory)
    plan.reactome_release = current_reactome_release(session)
    plan.last_info = read_export_info(plan.output_file)
    if (plan.output_file.exists() and plan.last_info and plan.reactome_release
            and str(plan.last_info.get("reactome_release")) == plan.reactome_release):
        plan.up_to_date = True

    tag = f"Release{plan.reactome_release}" if plan.reactome_release else "latest"
    try:
        manifest = _registry_manifest(tag, session)
        if manifest is None and tag != "latest":
            plan.notes.append(f"The image for release {plan.reactome_release} ({IMAGE_REPO}:{tag}) is not "
                              f"published yet; 'latest' would be used, and its release may differ from "
                              f"the downloaded flat files.")
            tag = "latest"
            manifest = _registry_manifest(tag, session)
        if manifest:
            plan.image_found = True
            plan.download_bytes = sum(layer["size"] for layer in manifest.get("layers", []))
            plan.disk_bytes_estimate = int(plan.download_bytes * IMAGE_DISK_RATIO)
            plan.image_created = manifest.get("_created")
    except Exception as e:
        plan.notes.append(f"Could not read the image size from the registry: {e}")
    plan.image = f"{IMAGE_REPO}:{tag}"

    plan.docker_cli = shutil.which("docker") is not None
    if plan.docker_cli:
        try:
            plan.docker_root = _docker("info", "--format", "{{.DockerRootDir}}", timeout=30).stdout.strip()
            plan.docker_running = True
        except Exception:
            plan.docker_running = False
        if plan.docker_root:
            try:
                plan.docker_free_bytes = shutil.disk_usage(plan.docker_root).free
            except OSError:
                pass  # root dir not readable by this user
        if plan.docker_running:
            plan.image_present_locally = _docker("image", "inspect", plan.image, check=False).returncode == 0
    return plan


def _gb(n: int | None) -> str:
    return "?" if n is None else f"{n / 1e9:.1f} GB"


def existing_file_summary(plan: ExportPlan) -> str:
    """One line about the file already in the output folder, if any."""
    out = plan.output_file
    if not out.exists():
        return "none"
    st = out.stat()
    size = f"{st.st_size / 1e6:.0f} MB, modified {datetime.fromtimestamp(st.st_mtime).date()}"
    info = plan.last_info
    if not info:
        return f"present ({size}), release unknown: not built by this exporter (e.g. placed by hand)"
    built = str(info.get("exported_at", "?"))[:10]
    release = info.get("reactome_release") or "unknown"
    return f"release {release}, built {built} ({size})"


def choice_text(plan: ExportPlan) -> str:
    """The three answers, with what skip means for the file already in the folder."""
    if plan.output_file.exists():
        skip = "do not build it; the copy already in the folder (\"Existing file\" above) is kept and used"
    else:
        skip = ("do not build it; there is no copy in the folder, so the reaction-to-pathway\n"
                "           and protein-role adapters will have no input")
    return ("How should this file be built? The other Reactome files are downloaded either way.\n"
            "  auto   - start the image here, export, then remove the container and the image\n"
            "  manual - print the commands, so you can run them yourself (here or on another machine)\n"
            f"  skip   - {skip}")


def describe_plan(plan: ExportPlan) -> str:
    """The text shown before asking how to build the file."""
    lines = ["",
             "Reactome reaction exporter (reactome/reactome_reaction_exporter_All_species.txt)",
             "-" * 78,
             "This file is not a public download. It is built by querying the Reactome graph",
             "database, which runs from a Docker image.",
             ""]
    rel = plan.reactome_release or "unknown"
    lines.append(f"  Current Reactome release : {rel}")
    if plan.up_to_date:
        lines.append(f"  Existing file            : already built from release {rel}; nothing to do")
    else:
        lines.append(f"  Existing file            : {existing_file_summary(plan)}")
    lines.append(f"  Image                    : {plan.image}"
                 + (f" (built {plan.image_created[:10]})" if plan.image_created else ""))
    if plan.image_present_locally:
        lines.append("  Download                 : none, the image is already on this machine")
    else:
        lines.append(f"  Download                 : {_gb(plan.download_bytes)} (compressed image)")
    lines.append(f"  Disk                     : about {_gb(plan.disk_bytes_estimate)} for the unpacked image"
                 f" ({IMAGE_DISK_RATIO_NOTE})")
    if plan.disk_bytes_estimate and plan.download_bytes and not plan.image_present_locally:
        lines.append(f"                             peak while pulling about"
                     f" {_gb(plan.disk_bytes_estimate + plan.download_bytes)}; freed when the image is removed")
    lines.append("  Output file              : about 0.1 GB (release 99: 747,891 rows; release 95: 718,196)")
    if plan.docker_root:
        lines.append(f"  Free space for Docker    : {_gb(plan.docker_free_bytes)} in {plan.docker_root}")
    lines.append(f"  Memory                   : container capped at {plan.container_memory}"
                 f" (Neo4j heap {DEFAULT_HEAP}, page cache {DEFAULT_PAGECACHE})")
    last = plan.last_info or {}
    if last.get("startup_seconds") or last.get("seconds"):
        pull = f"pull {last['pull_seconds']:.0f} s, " if last.get("pull_seconds") else ""
        lines.append(f"  Time, last run           : {pull}database start {last.get('startup_seconds', '?')} s,"
                     f" export {last.get('seconds', '?')} s")
    else:
        lines.append("  Time                     : not measured on this machine yet; on another one (22 Dec 2026):"
                     " pull 37 s, database start 22 s, export 67 s")
    if not plan.docker_cli:
        lines.append("  Docker                   : NOT FOUND - automatic mode is not possible")
    elif not plan.docker_running:
        lines.append("  Docker                   : installed, but the daemon is not reachable by this user")
    if (plan.docker_free_bytes is not None and plan.disk_bytes_estimate is not None
            and plan.docker_free_bytes < plan.disk_bytes_estimate * 1.5):
        lines.append("  WARNING                  : little free space for Docker")
    for note in plan.notes:
        lines.append(f"  NOTE: {note}")
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# manual mode: commands for the user
# ---------------------------------------------------------------------------

def manual_commands(plan: ExportPlan, input_dir: Path, port: int = 7688,
                    name: str = "reactome-graphdb") -> str:
    image = plan.image or f"{IMAGE_REPO}:latest"
    return "\n".join([
        "",
        "Build the Reactome reaction exporter yourself:",
        "",
        f"  docker pull {image}",
        f"  docker run -d --name {name} --memory {plan.container_memory} -p 127.0.0.1:{port}:7687 \\",
        f"    -e NEO4J_dbms_memory_heap_initial__size={DEFAULT_HEAP} -e NEO4J_dbms_memory_heap_max__size={DEFAULT_HEAP} \\",
        f"    -e NEO4J_dbms_memory_pagecache_size={DEFAULT_PAGECACHE} \\",
        f"    {image}",
        f"  docker logs -f {name}      # wait for the line ending in 'Started.', then Ctrl+C",
        "",
        "  python -m biocypher_dataset_downloader.reactome_exporter \\",
        f"    --output-dir {input_dir} --neo4j-uri bolt://localhost:{port}"
        + (f" --release {release_from_image(image)}" if release_from_image(image) else ""),
        "",
        f"  docker rm -f {name}",
        f"  docker rmi {image}         # frees the disk space of the image",
        "",
        f"The file is written to {Path(input_dir) / OUTPUT_REL_PATH}.",
        "",
    ])


# ---------------------------------------------------------------------------
# auto mode: run the image, export, clean up
# ---------------------------------------------------------------------------

def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_for_bolt(uri: str, container: str, timeout: int) -> None:
    from neo4j import GraphDatabase

    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        state = _docker("inspect", "-f", "{{.State.Running}}", container, check=False).stdout.strip()
        if state != "true":
            logs = _docker("logs", "--tail", "40", container, check=False)
            raise ReactomeExportError(f"the container stopped while starting:\n{logs.stdout}{logs.stderr}")
        try:
            with GraphDatabase.driver(uri, auth=None) as driver:
                driver.verify_connectivity()
            return
        except Exception as e:  # not ready yet
            last_error = e
            time.sleep(5)
    raise ReactomeExportError(f"the database did not answer within {timeout} s ({last_error})")


def run_auto_export(plan: ExportPlan, keep_image: bool = False,
                    startup_timeout: int = DEFAULT_STARTUP_TIMEOUT) -> dict:
    """Pull the image, start a capped container, export, and always remove the container.

    The image is removed afterwards unless keep_image is set or it was already on the
    machine before this run. Returns the export info that is also written next to the file.
    """
    if not plan.docker_cli:
        raise ReactomeExportError("docker is not installed")
    if not plan.docker_running:
        raise ReactomeExportError("the Docker daemon is not reachable by this user")
    image = plan.image
    pulled_here = False
    if not plan.image_present_locally:
        logger.info(f"Reactome export: pulling {image} ({_gb(plan.download_bytes)}) ...")
        t_pull = time.monotonic()
        subprocess.run(["docker", "pull", image], check=True)
        pulled_here = True
        pull_seconds = round(time.monotonic() - t_pull, 1)
    else:
        pull_seconds = None

    name = f"reactome-graphdb-export-{os.getpid()}"
    port = _free_port()
    uri = f"bolt://127.0.0.1:{port}"
    t0 = time.monotonic()
    try:
        _docker("run", "-d", "--name", name, "--memory", plan.container_memory,
                "-p", f"127.0.0.1:{port}:7687",
                "-e", f"NEO4J_dbms_memory_heap_initial__size={DEFAULT_HEAP}",
                "-e", f"NEO4J_dbms_memory_heap_max__size={DEFAULT_HEAP}",
                "-e", f"NEO4J_dbms_memory_pagecache_size={DEFAULT_PAGECACHE}",
                image, timeout=120)
        logger.info(f"Reactome export: started container {name}; waiting for the database ...")
        _wait_for_bolt(uri, name, startup_timeout)
        startup_seconds = round(time.monotonic() - t0, 1)
        result = export_reactome_reactions(plan.output_file, uri)
    finally:
        _docker("rm", "-f", name, check=False)
        if pulled_here and not keep_image:
            logger.info(f"Reactome export: removing image {image}")
            _docker("rmi", image, check=False, timeout=300)

    release, release_from = result["db_version"], "database"
    if release is None:
        release, release_from = release_from_image(image), "image tag"
    info = {
        "reactome_release": str(release) if release is not None else None,
        "reactome_release_from": release_from if release is not None else None,
        "current_release_at_export": plan.reactome_release,
        "image": image,
        "image_created": plan.image_created,
        "rows": result["rows"],
        "pull_seconds": pull_seconds,
        "startup_seconds": startup_seconds,
        "seconds": result["seconds"],
        "container_memory": plan.container_memory,
        "exported_at": datetime.now().isoformat(timespec="seconds"),
        "mode": "auto",
    }
    if plan.reactome_release and info["reactome_release"] and info["reactome_release"] != plan.reactome_release:
        logger.warning(f"Reactome export: the database is release {info['reactome_release']} but the "
                       f"current release (the downloaded flat files) is {plan.reactome_release}")
    write_export_info(plan.output_file, info)
    return info


# ---------------------------------------------------------------------------
# Command line: export from a database that is already running (manual mode)
# ---------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(
        prog="python -m biocypher_dataset_downloader.reactome_exporter",
        description="Build <output-dir>/reactome/reactome_reaction_exporter_All_species.txt from a "
                    "Reactome graph database that is already running. download_data.py does the "
                    "same, starting the database itself, with --reactome-export auto.")
    ap.add_argument("--output-dir", required=True, type=Path,
                    help="the species input dir (the --output-dir of download_data)")
    ap.add_argument("--neo4j-uri", default="bolt://localhost:7688")
    ap.add_argument("--neo4j-user", default=None, help="only for a database with authentication")
    ap.add_argument("--neo4j-password", default=None, help="only for a database with authentication")
    ap.add_argument("--ref-db", default="UniProt", help="reference database display name")
    ap.add_argument("--release", default=None,
                    help="Reactome release of the image you started (e.g. 99, from its tag ReleaseNN); "
                         "recorded when the database itself has no release number")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

    output_file = args.output_dir / OUTPUT_REL_PATH
    try:
        result = export_reactome_reactions(output_file, args.neo4j_uri, args.neo4j_user,
                                           args.neo4j_password, args.ref_db)
    except Exception as e:
        logger.error(f"Reactome export failed: {e}")
        return 1
    current = current_reactome_release()
    db_release = str(result["db_version"]) if result["db_version"] is not None else args.release
    if db_release is None:
        logger.warning("The Reactome release is unknown (not in the database, no --release); the "
                       "downloader will not recognise this file as current and will rebuild it.")
    if current and db_release and current != db_release:
        logger.warning(f"The database is Reactome release {db_release}, but the current release "
                       f"(the flat files download_data fetches) is {current}.")
    write_export_info(output_file, {
        "reactome_release": db_release,
        "current_release_at_export": current,
        "image": None,
        "rows": result["rows"],
        "seconds": result["seconds"],
        "exported_at": datetime.now().isoformat(timespec="seconds"),
        "mode": "manual",
    })
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
