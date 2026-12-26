from collections import defaultdict
import csv
import gzip
import re
from biocypher_metta.adapters import Adapter
from biocypher_metta.adapters.helpers import check_genomic_location
from biocypher_metta.processors import GOSubontologyProcessor

# Example RNAcentral bed input file:
# chr1    10244    10273    URS000035F234_9606    0    -    10244    10273    63,125,151    2    19,5    0,24    .    piRNA    PirBase
# chr1    14396    29331    URS0002033896_9606    0    -    14396    29331    63,125,151    8    433,69,970,198,510,147,99,4594    0,573,1399,2461,2836,3518,3871,10341    .    lncRNA    ENA,GeneCards
# chr1    14404    119856    URS0001A132AA_9606    0    -    14404    119856    63,125,151    12    425,69,515,159,198,510,147,99,154,904,150,211    0,565,1391,2202,2453,2828,3510,3863,10333,76321,77686,105241    .    lncRNA    ENA,GeneCards,MalaCards

# Example RNAcentral rfam annotation input file:
# URS0000000006_1317357    GO:0003735    Rfam:RF02541
# URS0000000006_1317357    GO:0005840    Rfam:RF02541
# URS0000000008_381046    GO:0030533    Rfam:RF00005


# Fly data:
# https://ftp.ebi.ac.uk/pub/databases/RNAcentral/current_release/genome_coordinates/bed/drosophila_melanogaster.BDGP6.54.bed.gz
# http://ftp.ebi.ac.uk/pub/databases/RNAcentral/current_release/go_annotations/rnacentral_rfam_annotations.tsv.gz                   #  <---:::  FOR ALL SPECIES

# ID mappings:
# https://ftp.ebi.ac.uk/pub/databases/RNAcentral/current_release/id_mapping/database_mappings/

# Chromosomes of the primary assemblies (hsa, mmu, rno, dmel, cel), as RNAcentral names them
# in its BED files (1-2 digit numbers: dmel names some scaffolds with long numbers).
# Alternate haplotypes, patches, unplaced/unlocalised scaffolds and the
# dmel rDNA scaffold do not match.
PRIMARY_CHROMOSOME = re.compile(
    r'^chr(\d{1,2}|[XYWZ]|M|MT|MtDNA|mitochondrion_genome|2L|2R|3L|3R|I|II|III|IV|V)$')


def is_primary_chromosome(chrom):
    return bool(PRIMARY_CHROMOSOME.match(chrom))


def rnacentral_id(raw_id):
    """Node id of an RNAcentral ncRNA: the species-specific id URS…_<taxon>.

    The URS part alone names a sequence, not a species' RNA: identical sequences in two
    species (short piRNAs, conserved snRNAs) would share it, and in a multi-species
    database their nodes would be merged.
    """
    return raw_id.strip()


class RNACentralAdapter(Adapter):
    # Coordinate convention of the source file(s); see README 'Genomic coordinates'.
    # Stored KG position = source position + offset.
    COORDINATES = {
        'source_convention': '0-based half-open',
        'source_assembly': {
            9606: 'GRCh38',
            10090: 'GRCm39',
            7227: 'BDGP6.54',
            6239: 'WBcel235',
            10116: 'GRCr8',
        },
        'start_offset': 1,
        'end_offset': 0,
        'note': 'RNAcentral genome_coordinates BED',
    }

    INDEX = {'chr': 0, 'coord_start': 1, 'coord_end': 2, 'id': 3, 'rna_type': 13}

    def __init__(self, filepath, rfam_filepath, write_properties, add_provenance, taxon_id,
                 type=None, label=None,
                 chr=None, start=None, end=None,
                 go_subontology_processor=None, primary_chromosomes_only=True):
        self.filepath = filepath
        self.rfam_filepath = rfam_filepath
        self.chr = chr
        self.start = start
        self.end = end
        self.type = type
        self.label = label
        self.write_properties = write_properties
        self.add_provenance = add_provenance
        self.source = 'RNAcentral'
        self.version = '28'
        self.source_url = 'https://rnacentral.org/downloads'
        self.taxon_id = taxon_id
        self.primary_chromosomes_only = primary_chromosomes_only

        self.subontology = None

        # Determine subontology based on label
        if label == 'biological_process_rna':
            self.subontology = 'biological_process'
        elif label == 'molecular_function_rna':
            self.subontology = 'molecular_function'
        elif label == 'cellular_component_rna':
            self.subontology = 'cellular_component'

        # Use provided GO subontology processor or create new one
        if go_subontology_processor is None:
            self.go_subontology_processor = GOSubontologyProcessor()
            self.go_subontology_processor.load_or_update()
        else:
            self.go_subontology_processor = go_subontology_processor

        self.subontology_mapping = self.go_subontology_processor.mapping
        self.seen_edges = set()

        super(RNACentralAdapter, self).__init__(write_properties, add_provenance)

    def get_nodes(self):
        """One node per ncRNA (URS…_<taxon>), with every locus it maps to.

        The BED has one row per locus, and a third of the human rows repeat an id
        (multi-copy RNAs: piRNA, rRNA, tRNA...). One node per row gave the same id
        several times with different coordinates, and the database kept only the
        last. Now chr/start/end are the first locus in the file, `locations` lists
        all of them (chr_start_end, 1-based; no ':' because the writers strip text before one as a CURIE prefix) and `location_count` counts them.
        Loci on alternate haplotypes, patches and unplaced scaffolds (off the
        primary assembly) are left out of the list when the RNA also maps to a
        primary chromosome, because they are mostly copies of the primary locus
        and nothing else in the graph uses those contigs. An RNA found only off
        the primary assembly (MHC haplotypes, rDNA scaffolds...) still gets a node,
        with those loci and `primary_assembly` False. With
        primary_chromosomes_only=False every locus is listed.
        """
        rnas = {}  # id -> [chr, start, end, rna_type, [extra loci]], primary loci
        off_primary = {}  # same, for loci off the primary assembly
        with gzip.open(self.filepath, 'rt') as input:
            for line in input:
                infos = line.split('\t')
                chr = infos[RNACentralAdapter.INDEX['chr']]
                start = int(infos[RNACentralAdapter.INDEX['coord_start']].strip())+1 # +1 since it is 0 indexed coordinate
                end = int(infos[RNACentralAdapter.INDEX['coord_end']].strip())
                if not check_genomic_location(self.chr, self.start, self.end, chr, start, end):
                    continue
                primary = is_primary_chromosome(chr)
                if not primary:
                    # the BED names each patch/haplotype twice: chrHSCHR6_MHC_COX_CTG1 and chrCHR_HSCHR6_MHC_COX_CTG1
                    if chr.startswith('chrCHR_'):
                        chr = 'chr' + chr[len('chrCHR_'):]
                target = rnas if primary or not self.primary_chromosomes_only else off_primary
                rna_id = rnacentral_id(infos[RNACentralAdapter.INDEX['id']])
                entry = target.get(rna_id)
                if entry is None:
                    target[rna_id] = [chr, start, end,
                                      infos[RNACentralAdapter.INDEX['rna_type']].strip(), None, primary]
                elif (chr, start, end) != (entry[0], entry[1], entry[2]):
                    # the same locus can come twice (e.g. one row per strand or exon layout)
                    locus = f'{chr}_{start}_{end}'
                    entry[5] = entry[5] or primary
                    if entry[4] is None:
                        entry[4] = [locus]
                    elif locus not in entry[4]:
                        entry[4].append(locus)

        for rna_id, entry in off_primary.items():
            if rna_id not in rnas:
                rnas[rna_id] = entry
        del off_primary

        for rna_id, (chr, start, end, rna_type, extra, primary) in rnas.items():
            props = {}
            if self.write_properties:
                props['chr'] = chr
                props['start'] = start
                props['end'] = end
                props['rna_type'] = rna_type
                props['taxon_id'] = f'{self.taxon_id}'
                props['locations'] = [f'{chr}_{start}_{end}'] + (extra or [])
                props['location_count'] = len(props['locations'])
                props['primary_assembly'] = primary
            if self.add_provenance:
                props['source'] = self.source
                props['source_url'] = self.source_url
            yield rna_id, self.label, props

    def get_edges(self):
        with gzip.open(self.rfam_filepath, 'rt') as input:
            reader = csv.reader(input, delimiter='\t')
            for line in reader:
                rna_id, go_term, rfam = line
                # 'URS0000000001', 'RF00177', '109.4', '3.3e-33', '2', '200', '29', '230', 'Bacterial small subunit ribosomal RNA']
                if not rna_id.endswith(f'_{self.taxon_id}'):
                    continue
                #CURIE format for RNAcentral ID
                rna_id = f"RNACENTRAL:{rnacentral_id(rna_id)}"

                # Skip if subontology doesn't match
                if self.subontology and self.subontology_mapping:
                    go_subontology = self.subontology_mapping.get(go_term)
                    if go_subontology != self.subontology:
                        continue

                edge = (rna_id, go_term, self.label)
                if edge in self.seen_edges:
                    continue
                self.seen_edges.add(edge)

                props = {}
                if self.write_properties:
                    props['rfam'] = rfam
                    props['taxon_id'] = f'{self.taxon_id}'
                    if self.add_provenance:
                        props['source'] = self.source
                        props['source_url'] = self.source_url
                
                yield rna_id, go_term, self.label, props