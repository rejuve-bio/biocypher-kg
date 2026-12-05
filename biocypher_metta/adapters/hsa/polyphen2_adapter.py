import gzip
from biocypher_metta.adapters import Adapter
from biocypher_metta.adapters.helpers import to_float, check_genomic_location, build_variant_id

# Coordinates: this adapter parses the UCSC dbNSFP PolyPhen2 dump (hg38, BED-style,
# 0-based start), so start + 1 is used for the variant ID.
# Note: the PolyPhen-2 WHESS download (https://genetics.bwh.harvard.edu/downloads/pph2/whess/)
# is a different format, on hg19 with 1-based chromosome coordinates. See Adzhubei et al. 2013,
# Curr Protoc Hum Genet Unit 7.20, Table 7.20.1:
# https://genetics.bwh.harvard.edu/wiki/!pph2/_media/hg0720.pdf

# Columns (bigBedToBed dump of dbNsfpPolyPhen2.bb; schema in the file's autoSql and at
# https://github.com/ucscGenomeBrowser/kent/blob/master/src/hg/lib/dbNsfpPolyPhen2.as):
#   chrom  chromStart  chromEnd  refAl  uniProtAaPos
#   then 3 slots, one per alternate allele:
#   altAlN  hDivScoreN  hDivPredN  hVarScoreN  hVarPredN    (N = 1, 2, 3)
# The alternate base is stored in the slot (altAlN); unused slots hold '.'.
# Sample rows:
# chr1	69090	69091	A	1	C	0.0	B	0.0	B	G	0.0	B	0.0	B	T	0.0	B	0.0	B
# chr1	69091	69092	T	1	A	0.0	B	0.001	B	C	0.0	B	0.0	B	G	0.001	B	0.003	B
# chr1	69093	69094	G	2	A	0.845	P	0.33	B	C	0.123	B	0.017	B	T	0.123	B	0.017	B

class PolyPhen2Adapter(Adapter):
    # Coordinate convention of the source file(s); see README 'Genomic coordinates'.
    # Stored KG position = source position + offset.
    COORDINATES = {
        'source_convention': '0-based half-open',
        'source_assembly': 'GRCh38',
        'start_offset': 1,
        'end_offset': 0,
        'note': 'UCSC dbNSFP PolyPhen2 bigBed dump; the start is only used in the variant ID',
    }

    INDEX = {'chr': 0, 'start': 1, 'end': 2, 'ref': 3, 'uniprot_aa_pos': 4}
    # Alternate-allele slots: column of altAlN, then score/prediction offsets within the slot.
    ALT_SLOTS = (5, 10, 15)
    SLOT = {'alt': 0, 'score_hdiv': 1, 'pred_hdiv': 2, 'score_hvar': 3, 'pred_hvar': 4}

    def __init__(self, filepath, write_properties, add_provenance, label,
                 chr=None, start=None, end=None, taxon_id=9606):
        self.filepath = filepath
        self.taxon_id = taxon_id
        self.chr = chr
        self.start = start
        self.end = end
        self.label = label
        self.source = 'PolyPhen-2'
        self.version = ''
        self.source_url = 'https://hgdownload.soe.ucsc.edu/gbdb/hg38/dbNsfp/dbNsfpPolyPhen2.bb'
        super(PolyPhen2Adapter, self).__init__(write_properties, add_provenance)

    def _get_prediction(self, prediction):
        if prediction == 'D':
            return 'probably damaging'
        elif prediction == 'P':
            return 'possibly damaging'
        elif prediction == 'B':
            return 'benign'
        else:
            return 'unknown'

    def get_nodes(self):
        # The file is sorted by position, so a variant can only repeat within one
        # position; keep the IDs of the current position only (memory stays flat).
        current_pos = None
        seen_at_pos = set()
        with gzip.open(self.filepath, 'rt') as f:
            for line in f:
                data = line.rstrip('\n').split('\t')
                chr = data[self.INDEX['chr']]
                start = int(data[self.INDEX['start']]) + 1  # 0-based -> 1-based
                end = int(data[self.INDEX['end']])
                ref = data[self.INDEX['ref']]

                if not check_genomic_location(self.chr, self.start, self.end, chr, start, end):
                    continue

                if (chr, start) != current_pos:
                    current_pos = (chr, start)
                    seen_at_pos.clear()

                for slot in self.ALT_SLOTS:
                    if slot + self.SLOT['pred_hvar'] >= len(data):
                        break
                    alt = data[slot + self.SLOT['alt']]
                    if alt not in ('A', 'C', 'G', 'T') or alt == ref:
                        continue

                    score_hdiv = data[slot + self.SLOT['score_hdiv']]
                    pred_hdiv = data[slot + self.SLOT['pred_hdiv']]
                    score_hvar = data[slot + self.SLOT['score_hvar']]
                    pred_hvar = data[slot + self.SLOT['pred_hvar']]

                    if '.' in (score_hdiv, pred_hdiv, score_hvar, pred_hvar):
                        continue

                    try:
                        score_hdiv = to_float(score_hdiv)
                        score_hvar = to_float(score_hvar)
                    except ValueError:
                        continue

                    node_id = f"PolyPhen2:{build_variant_id(chr, start, ref, alt)}"
                    if node_id in seen_at_pos:
                        continue
                    seen_at_pos.add(node_id)

                    props = {}
                    if self.write_properties:
                        props['ref'] = ref
                        props['alt'] = alt
                        props['polyphen2_humdiv_score'] = score_hdiv
                        props['polyphen2_humdiv_prediction'] = self._get_prediction(pred_hdiv)
                        props['polyphen2_humvar_score'] = score_hvar
                        props['polyphen2_humvar_prediction'] = self._get_prediction(pred_hvar)
                        props['taxon_id'] = self.taxon_id

                    if self.add_provenance:
                        props['source'] = self.source
                        props['source_url'] = self.source_url

                    yield node_id, self.label, props
