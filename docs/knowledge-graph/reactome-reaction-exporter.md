# Reactome reaction exporter (all species)

`reactome/reactome_reaction_exporter_All_species.txt` lists, for every Reactome reaction of every species, the
UniProt proteins that take part in it and their roles. Two adapters read it:

- `ReactomeEdgesAdapter`: reaction → pathway edges;
- `ReactomeInferenceEdgesAdapter`: the protein-role edges.

Reactome publishes this table for human only (`reactome_reaction_exporter.txt`). The all-species file is not a public
download. Release 95 was a one-off export that Reactome made for us on request. From release 99 on, the downloader
builds the file itself, with
[`biocypher_dataset_downloader/reactome_exporter.py`](../../biocypher_dataset_downloader/reactome_exporter.py) (issue
[#326](https://github.com/rejuve-bio/biocypher-kg/issues/326); the first version was PR #329 by Eyerusalem Hailemariam).

## Which species use it

| Species | Source of the file |
|---|---|
| cel, dmel, mmu, rno | Built from the Reactome graph database (`reaction_exporter:` block of the `reactome` source) |
| hsa | The public human file, downloaded under the all-species name; nothing to build |

## How the file is built

Reactome ships its graph database as a Docker image, `public.ecr.aws/reactome/graphdb`. Each release has a tag
(`Release99`, ...) and `latest` points to the current one. The image runs Neo4j 4.4 Community without authentication,
with the Reactome graph loaded.

The exporter runs one Cypher query: Reactome's SequenceExporter query without its species filter. It writes one line
per (pathway, reaction, UniProt accession):

```
R-DME-1059683	R-DME-1112538	Phosphorylated STAT1, STAT3 form dimers	Q9VXX1	[input, output]
```

The columns are `pathway_id`, `reaction_id`, `reaction_name`, `uniprot_acc` and `role_in_reaction`. Like the release 95
file, it has **no header row**, because the adapters and `scripts/generate_connected_sample.py` read every line as data.
Next to the file, `reactome_reaction_exporter_All_species.txt.export_info.json` records:

- the Reactome release of the database;
- the current release at export time;
- the image;
- the row count;
- the database start-up and export times.

The download manifest copies this record under `sources.reactome.reaction_exporter`.

## What the downloader does

When `download_data` starts, before anything is downloaded, it checks whether a selected source has a
`reaction_exporter:` block. If one does, it shows what building the file costs and asks how to build it. The figures
are looked up when the downloader runs, and nothing is downloaded to get them:

```
Reactome reaction exporter (reactome/reactome_reaction_exporter_All_species.txt)
------------------------------------------------------------------------------
  Current Reactome release : 99
  Image                    : public.ecr.aws/reactome/graphdb:Release99 (built 2026-12-17)
  Download                 : 1.4 GB (compressed image)
  Disk                     : about 4.6 GB for the unpacked image (ratio measured on Release99: 1.39 GB -> 4.61 GB)
                             peak while pulling about 6.0 GB; freed when the image is removed
  Output file              : about 0.1 GB (release 95: 73 MB, 718,196 rows)
  Free space for Docker    : 17.9 GB in /var/lib/docker
  Memory                   : container capped at 8g (Neo4j heap 3G, page cache 4G)
  Time                     : not measured yet on this machine (the first run records it)

How should this file be built?
  auto   - start the image here, export, then remove the container and the image
  manual - print the commands, so you can run them yourself (here or on another machine)
  skip   - do not build it; the Reactome reaction adapters will have no input
Choice [auto]:
```

| Answer | What happens |
|---|---|
| `auto` (default) | Pulls the image of the current release and starts a container with capped memory on a free local port. Waits for the database, exports, and then removes the container. Removes the image too, unless it was already on the machine or `--keep-reactome-image` is given. |
| `manual` | Prints the commands (below) and goes on with the other downloads. |
| `skip` | Does not build the file. |

- **Choosing without the question:** pass `--reactome-export auto|manual|skip`, or `REACTOME_EXPORT=...` with
  `make download-direct`.
- **No terminal:** with no terminal to ask in, the downloader uses `auto`.
- **File already current:** if the file was built from the current release, the downloader keeps it, and there is no
  question.
- **When `auto` fails** (no Docker, the daemon is not reachable, the database does not start): the error report lists
  the file and the log prints the manual commands. The other downloads are not affected.

### Figures behind the estimates

Measured on 22 December 2026 for `Release99`, without running the image:

- **Download:** 1.39 GB, the sum of the compressed layers in the registry manifest.
- **Disk:** 4.61 GB, the layers decompressed and counted. Of that, the loaded database is 3.51 GB and the dump it was
  loaded from is 0.51 GB.
- **What the downloader reports:** the live download size and the disk estimate (download × 3.3).
- **Memory:** Neo4j sizes its heap and page cache from the host's RAM unless they are set. That can take most of a
  workstation's memory, so the container is capped at 8 GB: a 3 GB heap and a 4 GB page cache, which holds the whole
  3.5 GB store.
- **Time:** not measured yet. The first `auto` run records the start-up and export times, and later runs show them in
  the question.

## Manual mode

```bash
docker pull public.ecr.aws/reactome/graphdb:Release99
docker run -d --name reactome-graphdb --memory 8g -p 127.0.0.1:7688:7687 \
  -e NEO4J_dbms_memory_heap_initial__size=3G -e NEO4J_dbms_memory_heap_max__size=3G \
  -e NEO4J_dbms_memory_pagecache_size=4G \
  public.ecr.aws/reactome/graphdb:Release99
docker logs -f reactome-graphdb      # wait for the line ending in 'Started.', then Ctrl+C

python -m biocypher_dataset_downloader.reactome_exporter \
  --output-dir <species input dir> --neo4j-uri bolt://localhost:7688

docker rm -f reactome-graphdb
docker rmi public.ecr.aws/reactome/graphdb:Release99
```

- **Release check:** the exporter compares the database release with the current Reactome release. It warns when they
  differ, because the flat files that `download_data` fetches are always the current release.
- **Other machines:** the image can run elsewhere. In that case, copy the file and its `.export_info.json` into
  `<input dir>/reactome/`.

## Release

The downloader uses the image tag of the current release, which it reads from the Reactome Content Service
(`/ContentService/data/database/version`). That release matches the flat files it downloads from
`/download/current/`. If the new release's image is not published yet, the downloader uses `latest` and says so.

## Open points

- The export has not been run yet against `Release99`. Its row count and content still have to be compared with the
  release 95 file.
- The Python driver pinned in `pyproject.toml` (neo4j 6.x) lists Bolt 4.4 among its supported protocols, which is what
  Neo4j 4.4 speaks. This has not been checked against the image.
