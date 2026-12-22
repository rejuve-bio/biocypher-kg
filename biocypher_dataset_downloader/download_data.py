import sys
import click
import typer
import logging
from pathlib import Path
from typing import List, Optional
from typing_extensions import Annotated
from biocypher_dataset_downloader.download_manager import DownloadManager
from biocypher_dataset_downloader import reactome_exporter as rx

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
app = typer.Typer()

REPO_ROOT = Path(__file__).resolve().parent.parent


def _generate_connected_sample(config_file: str, output_dir: Path, size_budget: int):
    """Run scripts/generate_connected_sample.py against this download's output_dir,
    writing the filtered connected sample to samples/<species>/. Species is derived
    from config_file's parent directory (config/<species>/<species>_..._config.yaml).
    No-op (with a log message) for species that script doesn't support yet.
    """
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import generate_connected_sample as gcs

    species = Path(config_file).parent.name
    if species not in gcs.SPECIES:
        logging.info(
            f"generate_connected_sample.py has no config for species '{species}' yet — "
            f"skipping connected-sample generation."
        )
        return

    sample_output_dir = REPO_ROOT / "samples" / species
    anchor_genes_file = gcs.SPECIES[species]["anchor_genes_file"]
    logging.info(f"Generating connected sample for '{species}' -> {sample_output_dir} ...")
    gcs.generate_sample(
        species,
        input_dir=str(output_dir),
        output_dir=str(sample_output_dir),
        size_budget=size_budget,
        anchor_genes_file=anchor_genes_file,
        interactive=False,
    )
    logging.info("Connected sample generation complete.")


REACTION_EXPORT_MODES = ("ask", "auto", "manual", "skip")


def _choose_reaction_export_mode(config: dict, selected: list[str], output_dir: Path, mode: str) -> str:
    """Before any download: if a selected source builds the Reactome reaction exporter,
    show what building it costs and ask how to do it (unless --reactome-export says so).

    auto runs the Reactome graph database image and exports (the default, also when
    there is no terminal to ask in); manual prints the commands; skip leaves the file out.
    """
    sources = [s for s in selected if isinstance(config.get(s), dict) and 'reaction_exporter' in config[s]]
    if not sources:
        return 'skip'
    cfg = config[sources[0]]['reaction_exporter'] or {}
    plan = rx.plan_export(Path(output_dir) / cfg.get('output', rx.OUTPUT_REL_PATH))
    typer.echo(rx.describe_plan(plan))
    if plan.up_to_date:
        return 'auto'  # nothing to build; the manager keeps the file
    if mode != 'ask':
        typer.echo(f"--reactome-export {mode}")
        return mode
    if not sys.stdin.isatty():
        typer.echo("No terminal to ask in: building it automatically (use --reactome-export to choose).")
        return 'auto'
    typer.echo("How should this file be built?\n"
               "  auto   - start the image here, export, then remove the container and the image\n"
               "  manual - print the commands, so you can run them yourself (here or on another machine)\n"
               "  skip   - do not build it; the Reactome reaction adapters will have no input")
    return typer.prompt("Choice", type=click.Choice(['auto', 'manual', 'skip']), default='auto')


@app.command()
def download_data(
    output_dir: Annotated[Path, typer.Option(exists=False, file_okay=False, dir_okay=True)],
    config_file: str = "config/hsa/hsa_data_source_config.yaml",
    source: Annotated[Optional[List[str]], typer.Option(help="Source key to download; repeat to fetch several (--source reactome --source uniprot). Omit to download all.")] = None,
    sample_fraction: float = 0.01,
    no_checksum: Annotated[bool, typer.Option("--no-checksum", help="Skip sha256 checksums in the provenance manifest (faster on huge files).")] = False,
    sample_size_budget: Annotated[int, typer.Option(help="Node budget passed to generate_connected_sample.py.")] = 180,
    skip_sample_generation: Annotated[bool, typer.Option("--skip-sample-generation", help="Don't run generate_connected_sample.py after downloading.")] = False,
    reactome_export: Annotated[str, typer.Option(help="How to build reactome/reactome_reaction_exporter_All_species.txt when a selected source declares it: ask (default; auto when there is no terminal), auto, manual or skip.")] = "ask",
    keep_reactome_image: Annotated[bool, typer.Option("--keep-reactome-image", help="Keep the Reactome graph database image after an automatic export (it is removed by default).")] = False,
):
    """Download data sources defined in a species config YAML.

    Writes a provenance manifest (download_manifest.json) and append-only version
    history (versions.json) under the output directory. After a full download (no
    --source), automatically runs scripts/generate_connected_sample.py against
    output_dir to (re)build the connected KG sample under samples/<species>/, for
    species that script already supports.

    Examples:
        python download_data.py --output-dir data/hsa
        python download_data.py --output-dir data/dmel --config-file config/dmel/dmel_data_source_config.yaml
        python download_data.py --output-dir data/hsa --source reactome
        python download_data.py --output-dir data/hsa --source reactome --source uniprot
        python download_data.py --output-dir data/hsa --no-checksum
        python download_data.py --output-dir data/dmel --config-file config/dmel/dmel_data_source_config.yaml --skip-sample-generation
    """
    if reactome_export not in REACTION_EXPORT_MODES:
        raise typer.BadParameter(f"--reactome-export must be one of {', '.join(REACTION_EXPORT_MODES)}")
    config = DownloadManager(config_file, output_dir).config
    if source:
        unknown = [s for s in source if s not in config]
        if unknown:
            raise ValueError(f"Source(s) not found in config: {unknown}")
    selected = list(source) if source else [k for k, v in config.items() if isinstance(v, dict)]
    export_mode = _choose_reaction_export_mode(config, selected, output_dir, reactome_export)

    def _manager():
        return DownloadManager(config_file, output_dir, sample_fraction=sample_fraction,
                               compute_checksums=not no_checksum,
                               reaction_export_mode=export_mode,
                               keep_reactome_image=keep_reactome_image)

    try:
        if source:
            # A fresh manager per source: download_source() rebuilds the manifest from
            # the copy loaded at construction, so reusing one manager would drop the
            # sources fetched earlier in this run from download_manifest.json.
            for key in source:
                _manager().download_source(key)
        else:
            _manager().download_all()
    except Exception as e:
        logging.error(f"Download failed: {e}")
        raise

    if source or skip_sample_generation:
        return

    try:
        _generate_connected_sample(config_file, output_dir, sample_size_budget)
    except Exception as e:
        logging.error(f"Connected-sample generation failed (download itself succeeded): {e}")


if __name__ == "__main__":
    app()
