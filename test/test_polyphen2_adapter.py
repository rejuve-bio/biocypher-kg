"""Unit tests for biocypher_metta.adapters.hsa.polyphen2_adapter.

The input is the bigBedToBed dump of UCSC's dbNsfpPolyPhen2.bb (what the downloader
writes to polyphen2/dbNsfpPolyPhen2.bed.gz): chrom, chromStart (0-based), chromEnd,
refAl, uniProtAaPos, then 3 slots of altAlN, hDivScoreN, hDivPredN, hVarScoreN, hVarPredN.
The rows below are copied from the real file, plus made-up rows for the edge cases.
"""
import gzip

import pytest

from biocypher_metta.adapters.hsa.polyphen2_adapter import PolyPhen2Adapter

ROWS = [
    # real rows (chr1, first coding positions of OR4F5)
    "chr1\t69090\t69091\tA\t1\tC\t0.0\tB\t0.0\tB\tG\t0.0\tB\t0.0\tB\tT\t0.0\tB\t0.0\tB",
    "chr1\t69093\t69094\tG\t2\tA\t0.845\tP\t0.33\tB\tC\t0.123\tB\t0.017\tB\tT\t0.123\tB\t0.017\tB",
    # made up: only two alternate alleles, third slot unused
    "chr2\t500\t501\tC\t7\tA\t0.99\tD\t0.97\tD\tT\t0.5\tP\t0.2\tB\t.\t.\t.\t.\t.",
    # made up: ref A with a different score per allele (slots hold C, G, T in that order)
    "chr3\t700\t701\tA\t3\tC\t0.11\tB\t0.12\tB\tG\t0.61\tP\t0.62\tP\tT\t0.91\tD\t0.92\tD",
    # made up: missing score in slot 1 -> that allele is skipped
    "chr2\t600\t601\tT\t8\tA\t.\t.\t0.1\tB\tC\t0.2\tB\t0.3\tB\tG\t0.4\tB\t0.5\tP",
]


@pytest.fixture
def bed_gz(tmp_path):
    path = tmp_path / "dbNsfpPolyPhen2.bed.gz"
    with gzip.open(path, "wt") as f:
        f.write("\n".join(ROWS) + "\n")
    return path


def _nodes(path, **kwargs):
    adapter = PolyPhen2Adapter(str(path), write_properties=True, add_provenance=False,
                               label="snp", **kwargs)
    return {node_id: props for node_id, _, props in adapter.get_nodes()}


def test_alt_allele_comes_from_its_slot(bed_gz):
    nodes = _nodes(bed_gz)
    # chr1:69094 G>A is the only possibly-damaging call; it must keep its own scores
    ga = nodes["PolyPhen2:chr1_69094_G_A_GRCh38"]
    assert ga["alt"] == "A"
    assert ga["polyphen2_humdiv_score"] == pytest.approx(0.845)
    assert ga["polyphen2_humdiv_prediction"] == "possibly damaging"
    assert ga["polyphen2_humvar_score"] == pytest.approx(0.33)
    gc = nodes["PolyPhen2:chr1_69094_G_C_GRCh38"]
    assert gc["polyphen2_humdiv_score"] == pytest.approx(0.123)


def test_scores_follow_the_allele_not_a_fixed_column(bed_gz):
    # the slot order depends on the reference base; scores must stay with their allele
    nodes = _nodes(bed_gz)
    assert nodes["PolyPhen2:chr3_701_A_C_GRCh38"]["polyphen2_humdiv_score"] == pytest.approx(0.11)
    assert nodes["PolyPhen2:chr3_701_A_G_GRCh38"]["polyphen2_humdiv_score"] == pytest.approx(0.61)
    t = nodes["PolyPhen2:chr3_701_A_T_GRCh38"]
    assert t["polyphen2_humdiv_score"] == pytest.approx(0.91)
    assert t["polyphen2_humvar_prediction"] == "probably damaging"


def test_all_three_alleles_including_t(bed_gz):
    nodes = _nodes(bed_gz)
    assert {n for n in nodes if n.startswith("PolyPhen2:chr1_69091_")} == {
        "PolyPhen2:chr1_69091_A_C_GRCh38",
        "PolyPhen2:chr1_69091_A_G_GRCh38",
        "PolyPhen2:chr1_69091_A_T_GRCh38",
    }


def test_start_is_converted_to_1_based(bed_gz):
    nodes = _nodes(bed_gz)
    # 0-based chromStart 69090 -> 1-based position 69091
    assert "PolyPhen2:chr1_69091_A_C_GRCh38" in nodes
    assert not any("_69090_" in n for n in nodes)


def test_unused_slot_and_missing_scores_are_skipped(bed_gz):
    nodes = _nodes(bed_gz)
    assert {n for n in nodes if n.startswith("PolyPhen2:chr2_501_")} == {
        "PolyPhen2:chr2_501_C_A_GRCh38",
        "PolyPhen2:chr2_501_C_T_GRCh38",
    }
    assert nodes["PolyPhen2:chr2_501_C_A_GRCh38"]["polyphen2_humdiv_prediction"] == "probably damaging"
    assert {n for n in nodes if n.startswith("PolyPhen2:chr2_601_")} == {
        "PolyPhen2:chr2_601_T_C_GRCh38",
        "PolyPhen2:chr2_601_T_G_GRCh38",
    }


def test_location_filter(bed_gz):
    nodes = _nodes(bed_gz, chr="chr2", start=1, end=550)
    assert set(nodes) == {"PolyPhen2:chr2_501_C_A_GRCh38", "PolyPhen2:chr2_501_C_T_GRCh38"}
