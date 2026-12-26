"""RNAcentral ncRNA nodes: species-specific ids, one node per RNA with all its loci."""
import gzip

from biocypher_metta.adapters.rna_central_adapter import RNACentralAdapter, is_primary_chromosome

ROWS = [
    # chr, start(0-based), end, id, type
    ("chr1", 100, 130, "URS0000033B5D_9606", "piRNA"),
    ("chr11", 500, 530, "URS0000033B5D_9606", "piRNA"),
    ("chr11", 500, 530, "URS0000033B5D_9606", "piRNA"),             # same locus again
    ("chr1", 100, 130, "URS0000033B5D_9606", "piRNA"),              # first locus again
    ("chrKI270733.1", 9, 39, "URS0000033B5D_9606", "piRNA"),      # unplaced: skipped
    ("chr2", 10, 2000, "URS0002033896_9606", "lncRNA"),
    ("chrHSCHR6_MHC_COX_CTG1", 1, 50, "URS00000ALTONLY_9606", "misc_RNA"),  # only off-primary
    ("chrCHR_HSCHR6_MHC_COX_CTG1", 1, 50, "URS00000ALTONLY_9606", "misc_RNA"),  # same contig, other name
    ("chrHSCHR6_MHC_QBL_CTG1", 7, 56, "URS00000ALTONLY_9606", "misc_RNA"),
]


class _NoGO:
    mapping = {}


def _bed(tmp_path, rows):
    path = tmp_path / "rna.bed.gz"
    with gzip.open(path, "wt") as f:
        for chr_, s, e, rid, rtype in rows:
            cols = [chr_, str(s), str(e), rid, "0", "-", str(s), str(e), "0,0,0", "1", str(e - s), "0", ".", rtype, "ENA"]
            f.write("\t".join(cols) + "\n")
    return str(path)


def _nodes(tmp_path, **kw):
    a = RNACentralAdapter(_bed(tmp_path, ROWS), None, True, False, 9606,
                          type="non_coding_rna", label="non_coding_rna",
                          go_subontology_processor=_NoGO(), **kw)
    return {rid: props for rid, _, props in a.get_nodes()}


def test_one_node_per_rna_with_every_locus_and_a_species_id(tmp_path):
    nodes = _nodes(tmp_path)

    assert set(nodes) == {"URS0000033B5D_9606", "URS0002033896_9606", "URS00000ALTONLY_9606"}
    pi = nodes["URS0000033B5D_9606"]
    assert (pi["chr"], pi["start"], pi["end"]) == ("chr1", 101, 130)
    assert pi["locations"] == ["chr1_101_130", "chr11_501_530"]
    assert pi["location_count"] == 2
    assert pi["primary_assembly"] is True
    assert nodes["URS0002033896_9606"]["locations"] == ["chr2_11_2000"]


def test_rna_found_only_off_the_primary_assembly_keeps_its_node(tmp_path):
    alt = _nodes(tmp_path)["URS00000ALTONLY_9606"]

    assert alt["primary_assembly"] is False
    assert (alt["chr"], alt["start"]) == ("chrHSCHR6_MHC_COX_CTG1", 2)
    assert alt["locations"] == ["chrHSCHR6_MHC_COX_CTG1_2_50", "chrHSCHR6_MHC_QBL_CTG1_8_56"]


def test_off_primary_loci_can_be_kept(tmp_path):
    nodes = _nodes(tmp_path, primary_chromosomes_only=False)

    assert nodes["URS0000033B5D_9606"]["location_count"] == 3
    assert nodes["URS0000033B5D_9606"]["primary_assembly"] is True
    assert nodes["URS00000ALTONLY_9606"]["primary_assembly"] is False


def test_primary_chromosomes_of_each_species():
    for c in ["chr1", "chr22", "chrX", "chrY", "chrM", "chr2L", "chr3R", "chr4",
              "chrmitochondrion_genome", "chrIV", "chrMtDNA"]:
        assert is_primary_chromosome(c), c
    for c in ["chrKI270733.1", "chrGL000220.1", "chrHSCHR6_MHC_COX_CTG1", "chrCHR_HG76_PATCH",
              "chrrDNA", "chr211000022278879", "chrUnmapped_Scaffold_28_D1723", "chr1_KI270706v1_random"]:
        assert not is_primary_chromosome(c), c
