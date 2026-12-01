"""
ENA checks for analysis requests: is the study fetchable, and which runs (or assemblies) will the pipelines use?

Ported from the MGnify RT Helper extension (`lib/checks.js` suitability rules and `lib/emgapi.js`, which mirrors
what emgapi-v2's import does). Three parts:

- Pure rules (`evaluate` and helpers): ENA rows in, check items out. Unit-tested without network.
- `fetch_ena_data`: the ENA Portal API calls, through `workflows.ena_utils` (`ENAAPIRequest`, the DCC login from
  config for private studies). Only study accessions are sent to ENA, never requester data.
- `run_ena_checks`: fetches, evaluates for each analysis type of a request, saves the results on the request, links
  the ENA and MGnify study records if they already exist, and ends a "waiting for ENA" once nothing fails any more.
  It never creates or changes ENA or MGnify records: the flows do that.

The import rules mirror `workflows.ena_utils.ena_api_requests.get_study_readruns_from_ena`, `check_reads_fastq` and
`analyses.models.Run.set_experiment_type_by_metadata`. Those need a Prefect run or save to the database, so they
are mirrored here rather than called; `tests/test_ena_checks.py` checks the experiment type against the model's.
If emgapi's import rules change, change these too.
"""

from __future__ import annotations

import logging
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from typing import Callable, Optional

import httpx
from django.conf import settings
from django.db import transaction
from django.db.models import Q
from django.utils import timezone

import ena.models
from analyses.models import Run, Study
from analysis_requests.models import AnalysisRequest, RequestedAnalysis
from workflows.ena_utils.abstract import ENAPortalDataPortal, ENAPortalResultType
from workflows.ena_utils.analysis import ENAAnalysisFields, ENAAnalysisQuery
from workflows.ena_utils.ena_accession_matching import extract_all_accessions
from workflows.ena_utils.ena_policies import (
    ALLOWED_LIBRARY_SOURCE,
    COMMONLY_INCORRECT_LIBRARY_SOURCE,
    METAGENOME_SCIENTIFIC_NAME,
    PAIRED_END_LIBRARY_LAYOUT,
    PRIMARY_METAGENOME_ASSEMBLY_TYPE,
    SINGLE_END_LIBRARY_LAYOUT,
    ENALibrarySourcePolicy,
)
from workflows.ena_utils.read_run import ENAReadRunFields, ENAReadRunQuery
from workflows.ena_utils.requestors import ENAAccessException, ENAAPIRequest
from workflows.ena_utils.sample import ENASampleFields
from workflows.ena_utils.study import ENAStudyFields, ENAStudyQuery

logger = logging.getLogger(__name__)
EMG_CONFIG = settings.EMG_CONFIG

AMPLICON = RequestedAnalysis.AnalysisType.AMPLICON
RAW_READS = RequestedAnalysis.AnalysisType.RAW_READS
ASSEMBLY = RequestedAnalysis.AnalysisType.ASSEMBLY
ASSEMBLY_ANALYSIS = RequestedAnalysis.AnalysisType.ASSEMBLY_ANALYSIS

OK, INFO, WARN, FAIL = "ok", "info", "warn", "fail"
RANK = {OK: 0, INFO: 0, WARN: 1, FAIL: 2}

# Library strategies each flow fetches on its first import (policy only_if_correct_in_ena); None = all.
FETCHED_STRATEGIES: dict[str, Optional[list[str]]] = {
    AMPLICON: ["AMPLICON"],
    RAW_READS: ["WGS", "WGA", "RNA-SEQ"],
    ASSEMBLY: None,
}
SHOTGUN_STRATEGIES = ["WGS", "WGA", "RNA-SEQ"]
LONG_READ_PLATFORMS = ["PACBIO_SMRT", "OXFORD_NANOPORE"]
# Experiment types each analysis type analyses (the assembly flow assembles every imported run).
WANTED_EXPERIMENT_TYPES = {
    AMPLICON: [Run.ExperimentTypes.AMPLICON],
    RAW_READS: [
        Run.ExperimentTypes.METAGENOMIC,
        Run.ExperimentTypes.METATRANSCRIPTOMIC,
    ],
    ASSEMBLY: [Run.ExperimentTypes.METAGENOMIC, Run.ExperimentTypes.METATRANSCRIPTOMIC],
}
TYPE_NAMES = {
    AMPLICON: "the amplicon pipeline",
    RAW_READS: "raw-reads analysis",
    ASSEMBLY: "assembly",
    ASSEMBLY_ANALYSIS: "assembly analysis",
}

RUN_FIELDS = [
    ENAReadRunFields.RUN_ACCESSION,
    ENAReadRunFields.SAMPLE_ACCESSION,
    ENAReadRunFields.SECONDARY_SAMPLE_ACCESSION,
    ENAReadRunFields.FASTQ_MD5,
    ENAReadRunFields.FASTQ_FTP,
    ENAReadRunFields.LIBRARY_LAYOUT,
    ENAReadRunFields.LIBRARY_STRATEGY,
    ENAReadRunFields.LIBRARY_SOURCE,
    ENAReadRunFields.SCIENTIFIC_NAME,
    ENAReadRunFields.INSTRUMENT_PLATFORM,
]


# --- Data in and out ---------------------------------------------------------------------------


@dataclass
class CheckItem:
    level: str  # ok | info | warn | fail
    name: str  # topic, e.g. "Strategy", "FASTQ", "Study"
    text: str
    fact: str = ""  # short summary, e.g. "WGS ×30"


@dataclass
class ENAData:
    """What ENA says about a study. `access` is None when the study was not found."""

    accession: str
    access: Optional[str] = None  # "public" | "private"
    login_used: bool = False
    study_rows: list[dict] = field(default_factory=list)
    runs_by_portal: dict[str, list[dict]] = field(default_factory=dict)
    assemblies: Optional[int] = None  # primary metagenome assemblies, when asked for
    samples_found: Optional[list[str]] = (
        None  # the runs' samples found in ENA's sample index (None: not looked up)
    )
    error: Optional[str] = None


@dataclass
class CheckResult:
    verdict: str  # ok | warn | fail
    items: list[CheckItem]
    eligible: int  # runs (or assemblies) the pipeline will use
    total: int
    portal: Optional[str] = None
    suggest: dict = field(
        default_factory=dict
    )  # e.g. {"library_strategy_policy": "assume_other_also_matches"}
    other_types: list[str] = field(
        default_factory=list
    )  # other analysis types this study has data for

    def as_json(self) -> dict:
        return asdict(self)


def _up(value) -> str:
    return str(value or "").upper()


def _is_metagenome_name(name) -> bool:
    return METAGENOME_SCIENTIFIC_NAME in str(name or "").lower()


def _sample(accessions: list[str], n: int = 5) -> str:
    more = f" … (+{len(accessions) - n})" if len(accessions) > n else ""
    return ", ".join(accessions[:n]) + more


def _counts(runs: list[dict], field_name: str) -> Counter:
    return Counter(r.get(field_name) or "(empty)" for r in runs)


def _fmt(counter: Counter, n: int = 6) -> str:
    return ", ".join(f"{k} ×{v}" for k, v in counter.most_common(n))


# --- emgapi's import rules ---------------------------------------------------------------------


def fastq_layout(run: dict) -> tuple[bool, Optional[str], Optional[str]]:
    """Mirrors `check_reads_fastq`: (usable, inferred layout, note)."""
    files = sorted(str(run.get("fastq_ftp") or "").split(";"))
    layout = run.get("library_layout")
    if len(files) == 1:
        if not files[0]:
            return False, None, "no FASTQ files"
        if "_2.f" in files[0]:
            return False, None, "single FASTQ named _2"
        note = (
            "PAIRED in metadata but 1 FASTQ — processed as single-end"
            if layout == PAIRED_END_LIBRARY_LAYOUT
            else None
        )
        return True, SINGLE_END_LIBRARY_LAYOUT, note
    if any("_1" in f for f in files) and any("_2" in f for f in files):
        note = (
            "SINGLE in metadata but _1/_2 FASTQs — processed as paired-end"
            if layout == SINGLE_END_LIBRARY_LAYOUT
            else None
        )
        return True, PAIRED_END_LIBRARY_LAYOUT, note
    return False, None, f"{len(files)} FASTQs without _1/_2 names"


def library_source_ok(
    run: dict,
    policy: ENALibrarySourcePolicy = ENALibrarySourcePolicy.OVERRIDE_GENOMIC_IF_METAGENOMIC_SCIENTIFIC_NAME,
) -> bool:
    """Mirrors the library source check in `get_study_readruns_from_ena`."""
    source = run.get("library_source")
    if policy == ENALibrarySourcePolicy.OVERRIDE_ALL_TO_METAGENOMIC:
        return True
    if policy == ENALibrarySourcePolicy.ONLY_IF_METAGENOMIC_IN_ENA:
        return source in ALLOWED_LIBRARY_SOURCE
    return source in ALLOWED_LIBRARY_SOURCE or (
        source in COMMONLY_INCORRECT_LIBRARY_SOURCE
        and _is_metagenome_name(run.get("scientific_name"))
    )


def experiment_type(
    run: dict,
    policy: ENALibrarySourcePolicy = ENALibrarySourcePolicy.OVERRIDE_GENOMIC_IF_METAGENOMIC_SCIENTIFIC_NAME,
) -> str:
    """Mirrors `Run.set_experiment_type_by_metadata` (strategy policy only_if_correct_in_ena)."""
    source = _up(run.get("library_source"))
    strategy = str(run.get("library_strategy") or "").lower()
    metagenomic = source == "METAGENOMIC"
    metatranscriptomic = source == "METATRANSCRIPTOMIC"
    if policy == ENALibrarySourcePolicy.OVERRIDE_ALL_TO_METAGENOMIC:
        metagenomic = True
    elif (
        policy == ENALibrarySourcePolicy.OVERRIDE_GENOMIC_IF_METAGENOMIC_SCIENTIFIC_NAME
        and source in COMMONLY_INCORRECT_LIBRARY_SOURCE
        and _is_metagenome_name(run.get("scientific_name"))
    ):
        metagenomic = True

    if strategy == "rna-seq" and (metagenomic or metatranscriptomic):
        return Run.ExperimentTypes.METATRANSCRIPTOMIC
    if strategy in ("wgs", "wga") and metatranscriptomic:
        return Run.ExperimentTypes.METATRANSCRIPTOMIC
    if strategy in ("wgs", "wga") and metagenomic:
        return Run.ExperimentTypes.METAGENOMIC
    if strategy == "amplicon" and metagenomic:
        return Run.ExperimentTypes.AMPLICON
    return Run.ExperimentTypes.UNKNOWN


@dataclass
class RunFate:
    imported: bool
    analysed: bool = False
    reason: Optional[str] = None
    fastq_note: Optional[str] = None


def run_fate(run: dict, analysis_type: str) -> RunFate:
    """What emgapi does with one run on the first (default-policy) import for this analysis type."""
    strategies = FETCHED_STRATEGIES[analysis_type]
    if strategies is not None and _up(run.get("library_strategy")) not in strategies:
        return RunFate(
            False,
            reason=f"strategy {run.get('library_strategy') or '(empty)'} not fetched",
        )
    if not library_source_ok(run):
        return RunFate(
            False,
            reason=f'source {run.get("library_source") or "(empty)"} / "{run.get("scientific_name") or ""}" '
            "rejected by the source policy",
        )
    usable, _, note = fastq_layout(run)
    if not usable:
        return RunFate(False, reason=note)
    if analysis_type == ASSEMBLY:
        return RunFate(True, True, fastq_note=note)
    exp = experiment_type(run)
    analysed = exp in WANTED_EXPERIMENT_TYPES[analysis_type]
    reason = (
        None
        if analysed
        else f"experiment type {Run.ExperimentTypes(exp).label} — not analysed with the default policy"
    )
    return RunFate(True, analysed, reason=reason, fastq_note=note)


# --- Suitability (lib/checks.js) ---------------------------------------------------------------


def check_runs(
    runs: list[dict], analysis_type: str, is_private: bool
) -> tuple[list[CheckItem], int, dict]:
    """
    Per-topic suitability of the runs, following the run-book. Returns (items, runs eligible, suggestions).
    """
    total = len(runs)
    topics: dict[str, dict] = {}

    def topic(name, fact=""):
        return topics.setdefault(name, {"fact": fact, "notes": []})

    def note(name, level, text):
        topic(name)["notes"].append((level, text))

    suggest: dict = {}
    if is_private:
        note(
            "Access",
            INFO,
            "Private study — checked with the DCC login (Metagenome portal).",
        )
    topic("Strategy", _fmt(_counts(runs, "library_strategy")))
    topic("Source", _fmt(_counts(runs, "library_source")))
    topic("Organism", _fmt(_counts(runs, "scientific_name")))
    topic(
        "Reads",
        f"{_fmt(_counts(runs, 'library_layout'))} · {_fmt(_counts(runs, 'instrument_platform'))}",
    )

    strategy = lambda r: _up(r.get("library_strategy"))  # noqa: E731
    accessions = lambda rs: [r.get("run_accession") for r in rs]  # noqa: E731

    # strategy
    other = [r for r in runs if strategy(r) == "OTHER"]
    if analysis_type == AMPLICON:
        strategy_ok = lambda r: strategy(r) == "AMPLICON"  # noqa: E731
        wrong = [r for r in runs if not strategy_ok(r) and strategy(r) != "OTHER"]
        if other:
            note(
                "Strategy",
                WARN,
                f"{len(other)} runs have library_strategy OTHER — they are skipped unless you pick "
                '"assume_other_also_matches" when resuming.',
            )
            suggest["library_strategy_policy"] = "assume_other_also_matches"
        if wrong:
            note(
                "Strategy",
                FAIL if len(wrong) == total else WARN,
                f"{len(wrong)} runs are not amplicon ({_fmt(_counts(wrong, 'library_strategy'))}): "
                f"{_sample(accessions(wrong))}.",
            )
    else:
        strategy_ok = lambda r: strategy(r) in SHOTGUN_STRATEGIES  # noqa: E731
        amplicon = [r for r in runs if strategy(r) == "AMPLICON"]
        wrong = [
            r
            for r in runs
            if not strategy_ok(r) and strategy(r) not in ("AMPLICON", "OTHER")
        ]
        if amplicon and len(amplicon) == total:
            note(
                "Strategy",
                FAIL,
                f"All {total} runs are AMPLICON — this is an amplicon study, not shotgun.",
            )
        elif amplicon:
            note(
                "Strategy",
                WARN,
                f"Mixed study: {len(amplicon)} of {total} runs are AMPLICON. They are skipped by "
                f"{TYPE_NAMES[analysis_type]}; analysing them needs the amplicon flow.",
            )
        if other:
            note(
                "Strategy",
                WARN,
                f"{len(other)} runs have library_strategy OTHER — included only with "
                '"assume_other_also_matches".',
            )
            suggest["library_strategy_policy"] = "assume_other_also_matches"
        if wrong:
            note(
                "Strategy",
                WARN,
                f"{len(wrong)} runs have unexpected strategy "
                f"{_fmt(_counts(wrong, 'library_strategy'))}: {_sample(accessions(wrong))}.",
            )

    # source
    relabelled = [
        r
        for r in runs
        if r.get("library_source") in COMMONLY_INCORRECT_LIBRARY_SOURCE
        and _is_metagenome_name(r.get("scientific_name"))
    ]
    bad_source = [r for r in runs if not library_source_ok(r)]
    if relabelled:
        note(
            "Source",
            INFO,
            f'{len(relabelled)} runs are GENOMIC/OTHER with a "metagenome" organism — accepted by '
            "the default library source policy.",
        )
    if bad_source:
        organisms = ", ".join(list(_counts(bad_source, "scientific_name"))[:3])
        fix = (
            "ask the submitter to correct the library source / sample taxonomy in Webin."
            if is_private
            else 'choose a different library source policy (e.g. "override_all_to_metagenomic") when resuming.'
        )
        note(
            "Source",
            FAIL if len(bad_source) == total else WARN,
            f"{len(bad_source)} runs have source {_fmt(_counts(bad_source, 'library_source'))} with organism "
            f'"{organisms}" — not metagenomic metadata. If it is isolate/host genome data, it is not suitable. '
            f"If the data really is metagenomic, {fix}",
        )

    # FASTQ files
    no_fastq = [r for r in runs if not str(r.get("fastq_ftp") or "").strip(";")]
    topic(
        "FASTQ",
        (
            f"files for {total - len(no_fastq)} of {total} runs"
            if no_fastq
            else f"files for all {total} runs"
        ),
    )
    if no_fastq:
        note(
            "FASTQ",
            FAIL if len(no_fastq) == total else WARN,
            f"{len(no_fastq)} runs have no FASTQ files in ENA: {_sample(accessions(no_fastq))}.",
        )

    # assembly: long reads need a different assembler
    if analysis_type == ASSEMBLY:
        platforms = {_up(r.get("instrument_platform")) for r in runs}
        long_read = sorted(p for p in platforms if p in LONG_READ_PLATFORMS)
        if long_read and len(long_read) == len(platforms):
            note(
                "Assembler",
                WARN,
                f"Long-read data ({', '.join(long_read)}): choose an appropriate assembler "
                "(e.g. flye) when resuming.",
            )

    eligible = sum(
        1
        for r in runs
        if (
            strategy_ok(r)
            or (suggest.get("library_strategy_policy") and strategy(r) == "OTHER")
        )
        and library_source_ok(r)
        and str(r.get("fastq_ftp") or "").strip(";")
    )
    if not eligible:
        note(
            "Runs",
            FAIL,
            f"None of the {total} runs can go through {TYPE_NAMES[analysis_type]}.",
        )

    items = []
    for name, t in topics.items():
        level = (
            t["notes"][0][0] if t["notes"] else OK
        )  # the worst note's level, first one on ties
        for lv, _ in t["notes"]:
            if RANK[lv] > RANK[level]:
                level = lv
        items.append(
            CheckItem(
                level,
                name,
                " ".join(text for _, text in t["notes"]) or t["fact"],
                t["fact"],
            )
        )
    return items, eligible, suggest


# --- Import (lib/emgapi.js checkImport) --------------------------------------------------------


def check_import(
    data: ENAData, analysis_type: str
) -> tuple[list[CheckItem], list[dict], Optional[str], int]:
    """What emgapi's import will find. Returns (items, runs it will use, portal, runs analysed)."""
    items: list[CheckItem] = []

    def add(level, name, text):
        items.append(CheckItem(level, name, text))

    if not data.access:
        add(
            FAIL,
            "Study",
            "Study not found in ENA publicly or with the DCC login — emgapi will fail "
            '("not available publicly or privately"). Check consent on the Webin account, the accession, '
            "or whether the study is suspended.",
        )
        return items, [], None, 0

    study = data.study_rows[0]
    add(
        OK,
        "Study",
        f"fetchable {'privately (DCC login)' if data.access == 'private' else 'publicly'}"
        + ("" if study.get("study_title") else " (no title in ENA)"),
    )
    secondaries = extract_all_accessions(study.get("secondary_study_accession") or "")
    if not secondaries:
        add(
            WARN, "Accessions", "Study has no secondary accession (ERP/SRP/DRP) in ENA."
        )
    if len(secondaries) > 1:
        add(
            WARN,
            "Accessions",
            f"Study has several secondary accessions: {', '.join(secondaries)}.",
        )
    if not study.get("study_accession"):
        add(
            WARN,
            "Accessions",
            "Study has no primary (PRJ) accession — emgapi will use the secondary one.",
        )
    if len(data.study_rows) > 1:
        others = ", ".join(
            r.get("study_accession", "")
            + (
                f" ({r['secondary_study_accession']})"
                if r.get("secondary_study_accession")
                else ""
            )
            for r in data.study_rows[1:]
        )
        add(
            WARN,
            "Umbrella project",
            f"ENA returns {len(data.study_rows)} studies for this accession — probably an "
            f"umbrella project with child studies {others}. emgapi uses the first row "
            f"({study.get('study_accession')}); the data may belong in the child studies.",
        )

    metagenome = data.runs_by_portal.get(ENAPortalDataPortal.METAGENOME, [])
    ena_runs = data.runs_by_portal.get(ENAPortalDataPortal.ENA, [])
    portal = (
        ENAPortalDataPortal.METAGENOME
        if metagenome
        else ENAPortalDataPortal.ENA if ena_runs else None
    )
    runs = metagenome or ena_runs
    if not runs:
        hint = (
            " Private runs are only visible in the Metagenome portal: library source and sample taxonomy must be "
            "metagenomic."
            if data.access == "private"
            else ""
        )
        add(
            FAIL,
            "Runs",
            (
                "No read runs fetchable — the assembly flow will fail (it raises on an empty run list)."
                if analysis_type == ASSEMBLY
                else f"No read runs fetchable — emgapi will import nothing.{hint}"
            ),
        )
        return items, [], portal, 0

    if portal == ENAPortalDataPortal.METAGENOME and len(ena_runs) > len(metagenome):
        in_metagenome = {r.get("run_accession") for r in metagenome}
        missing = [
            r.get("run_accession")
            for r in ena_runs
            if r.get("run_accession") not in in_metagenome
        ]
        add(
            WARN,
            "Portal",
            f"Only {len(metagenome)} of {len(ena_runs)} runs are in the Metagenome portal; emgapi "
            f"fetches the Metagenome portal first, so the other {len(missing)} will not be imported: "
            f"{_sample(missing, 4)}.",
        )
    elif portal == ENAPortalDataPortal.ENA and data.access == "public":
        add(
            WARN,
            "Portal",
            "No runs in the Metagenome portal; emgapi will fall back to the ENA portal for this study.",
        )
    max_runs = EMG_CONFIG.ena.portal_max_readruns_to_fetch
    if len(runs) >= max_runs:
        add(WARN, "Run count", f"{len(runs)} runs — emgapi fetches at most {max_runs}.")

    fates = [(r, run_fate(r, analysis_type)) for r in runs]
    analysed = [r for r, f in fates if f.analysed]

    def by_reason(pairs):
        grouped: dict[str, list[str]] = {}
        for r, f in pairs:
            grouped.setdefault(f.reason, []).append(r.get("run_accession"))
        return grouped.items()

    skipped = [(r, f) for r, f in fates if not f.imported]
    for reason, accs in by_reason(skipped):
        add(
            FAIL if len(skipped) == len(runs) else WARN,
            "Not imported",
            f"{len(accs)} runs not imported: {reason} ({_sample(accs, 4)}).",
        )
    for reason, accs in by_reason(
        [(r, f) for r, f in fates if f.imported and not f.analysed]
    ):
        add(
            WARN,
            "Not analysed",
            f"{len(accs)} runs imported but not analysed: {reason} ({_sample(accs, 4)}).",
        )
    relaid = [(r, f) for r, f in fates if f.imported and f.fastq_note]
    if relaid:
        add(
            INFO,
            "FASTQ layout",
            f"{len(relaid)} runs: {relaid[0][1].fastq_note}"
            f"{' (and similar)' if len(relaid) > 1 else ''} ({_sample([r.get('run_accession') for r, _ in relaid], 4)}).",
        )

    no_sample = [
        r.get("run_accession") for r in analysed if not r.get("sample_accession")
    ]
    if no_sample:
        add(
            FAIL,
            "Samples",
            f"{len(no_sample)} runs have no sample_accession — emgapi cannot create their samples "
            f"({_sample(no_sample, 4)}).",
        )
    no_md5 = [r.get("run_accession") for r in analysed if not r.get("fastq_md5")]
    if no_md5:
        add(
            WARN,
            "Checksums",
            f"{len(no_md5)} runs have no FASTQ MD5 checksums ({_sample(no_md5, 4)}).",
        )
    if data.samples_found is not None:
        indexed = set(data.samples_found)
        not_indexed = sorted(
            {r.get("sample_accession") for r in analysed if r.get("sample_accession")}
            - indexed
        )
        if not_indexed:
            add(
                WARN,
                "Samples",
                f"{len(not_indexed)} samples are not (yet) in the ENA sample index — runs import without sample "
                f"metadata until sync_samples_with_ena backfills it ({_sample(not_indexed, 4)}).",
            )
        elif analysed:
            add(OK, "Samples", "all in the ENA sample index")

    verb = "assembled" if analysis_type == ASSEMBLY else "analysed"
    add(
        OK if analysed else FAIL,
        "MGnify import",
        f"{len(analysed)} of {len(runs)} runs will be {verb} ({portal} portal)",
    )
    return items, runs, portal, len(analysed)


# "Not imported" reasons that repeat a run-check topic: dropped when that topic already warns or fails.
SAME_CAUSE = [
    (": no FASTQ files", "FASTQ"),
    (": strategy ", "Strategy"),
    (": source ", "Source"),
]
STUDY_TOPICS = ["Study", "Accessions", "Umbrella project"]


def merge_items(
    run_items: list[CheckItem], import_items: list[CheckItem]
) -> list[CheckItem]:
    """One list without repeating the same cause (as `mergeCheckItems` in the extension)."""
    by_name = {i.name: i for i in run_items}
    kept = []
    for item in import_items:
        if item.name == "MGnify import":
            continue  # the summary says it
        if item.name == "Not imported":
            hit = next((t for marker, t in SAME_CAUSE if marker in item.text), None)
            same = by_name.get(hit) if hit else None
            if same and RANK[same.level] >= 1:
                if RANK[item.level] > RANK[same.level]:
                    same.level = item.level
                continue
        kept.append(item)
    merged = (
        [i for i in kept if i.name in STUDY_TOPICS]
        + run_items
        + [i for i in kept if i.name not in STUDY_TOPICS]
    )
    none_can = next(
        (
            i
            for i in merged
            if i.name == "Runs"
            and i.level == FAIL
            and i.text.startswith("None of the ")
        ),
        None,
    )
    if none_can and any(i is not none_can and i.level == FAIL for i in merged):
        merged.remove(none_can)
    return merged


# For a mixed study: which other type could analyse the runs this type skips.
OTHER_TYPES = {AMPLICON: [RAW_READS], RAW_READS: [AMPLICON], ASSEMBLY: [AMPLICON]}


def other_types_with_data(runs: list[dict], analysis_type: str) -> list[str]:
    """Other analysis types this study has usable runs for (a mixed study may need a second type)."""
    return [
        str(other)
        for other in OTHER_TYPES.get(analysis_type, [])
        if any(run_fate(r, other).analysed for r in runs)
    ]


def evaluate(data: ENAData, analysis_type: str) -> CheckResult:
    """All checks for one analysis type."""
    if data.error:
        return CheckResult(FAIL, [CheckItem(FAIL, "ENA", data.error)], 0, 0)

    if analysis_type == ASSEMBLY_ANALYSIS:
        items, _, _, _ = check_import(data, ASSEMBLY)
        items = [i for i in items if i.name in STUDY_TOPICS]
        count = data.assemblies or 0
        if data.access and count:
            items.append(
                CheckItem(
                    OK, "Assemblies", f"{count} primary metagenome assemblies in ENA"
                )
            )
        elif data.access:
            items.append(
                CheckItem(
                    FAIL,
                    "Assemblies",
                    "No primary metagenome assemblies in ENA for this study — "
                    "nothing to analyse. Check the study holding the assemblies (e.g. the TPA study).",
                )
            )
        verdict = (
            FAIL
            if any(i.level == FAIL for i in items)
            else WARN if any(i.level == WARN for i in items) else OK
        )
        return CheckResult(verdict, items, count, count)

    import_items, runs, portal, analysed = check_import(data, analysis_type)
    if not runs:
        return CheckResult(FAIL, import_items, 0, 0, portal)
    run_items, eligible, suggest = check_runs(
        runs, analysis_type, data.access == "private"
    )
    items = merge_items(run_items, import_items)
    if any(i.level == FAIL for i in items) or eligible == 0 or analysed == 0:
        verdict = FAIL
    elif any(i.level == WARN for i in items):
        verdict = WARN
    else:
        verdict = OK
    return CheckResult(
        verdict,
        items,
        analysed,
        len(runs),
        portal,
        suggest,
        other_types_with_data(runs, analysis_type),
    )


# --- ENA Portal API ----------------------------------------------------------------------------


def _study_query(accession: str):
    return ENAStudyQuery(study_accession=accession) | ENAStudyQuery(
        secondary_study_accession=accession
    )


# ENA's portal can take well over the HTTP client's default 5 s (run lists: 10–25 s seen).
ENA_TIMEOUT_SECONDS = 120
ENA_PARALLEL_REQUESTS = 4


def _search(params: dict, auth) -> list[dict]:
    """
    One ENA Portal API search (POST, so long queries fit), with a long timeout and one retry after a timeout
    (emgapi's ENAAPIRequest.get uses httpx's 5 s default). ENA's error answers are not always valid JSON.
    """
    for attempt in (1, 2):
        try:
            response = httpx.post(
                str(EMG_CONFIG.ena.portal_search_api),
                data=params,
                auth=auth,
                timeout=ENA_TIMEOUT_SECONDS,
            )
            break
        except httpx.TimeoutException:
            if attempt == 2:
                raise
    if httpx.codes.is_error(response.status_code):
        raise ENAAccessException(f"HTTP {response.status_code}")
    try:
        data = response.json() if response.text.strip() else []
    except ValueError:  # e.g. '[{"message":"Query: …' for a query ENA rejects
        raise ENAAccessException("ENA answered with an error instead of results")
    if isinstance(data, dict) and "message" in data:
        raise ENAAccessException(data["message"])
    return data or []


def _portal_search(request: ENAAPIRequest, auth) -> list[dict]:
    """A search described by emgapi's ENAAPIRequest, for one portal."""
    params = request.model_dump(by_alias=True)
    params["dataPortal"] = request.data_portals[0].value
    return _search(params, auth)


def _get(result, query, fields, portal, auth, limit=None) -> list[dict]:
    request = ENAAPIRequest(
        result=result, query=query, fields=fields, limit=limit, data_portals=[portal]
    )
    return _portal_search(request, auth)


SAMPLES_PER_QUERY = 100


def sample_search_params(samples: list[str], portal: ENAPortalDataPortal) -> dict:
    """
    One flat "a OR b OR …" query. emgapi's query classes nest every OR one level deeper, and ENA rejects such deep
    queries for 50 or more accessions (with an answer that is not even valid JSON).
    """
    return {
        "result": ENAPortalResultType.SAMPLE.value,
        "query": " OR ".join(f"sample_accession={a}" for a in samples),
        "fields": f"{ENASampleFields.SAMPLE_ACCESSION.value},{ENASampleFields.SECONDARY_SAMPLE_ACCESSION.value}",
        "dataPortal": portal.value,
        "format": "json",
        "limit": 0,
    }


def _indexed_samples(data: ENAData, auth) -> list[str]:
    """
    The runs' samples that ENA's sample index knows (as sync_sample_metadata_from_ena looks them up), 100 per query.
    Only the runs emgapi would fetch are used: the Metagenome portal's, else the ENA portal's.
    """
    runs = (
        data.runs_by_portal.get(ENAPortalDataPortal.METAGENOME)
        or data.runs_by_portal.get(ENAPortalDataPortal.ENA)
        or []
    )
    wanted = sorted(
        {r.get("sample_accession") for r in runs if r.get("sample_accession")}
    )
    # Private records below the study are only visible in the Metagenome portal.
    portal = ENAPortalDataPortal.METAGENOME if auth else ENAPortalDataPortal.ENA

    def lookup(chunk: list[str]) -> list[dict]:
        return _search(sample_search_params(chunk, portal), auth)

    chunks = [
        wanted[i : i + SAMPLES_PER_QUERY]
        for i in range(0, len(wanted), SAMPLES_PER_QUERY)
    ]
    found: set[str] = set()
    with ThreadPoolExecutor(
        max_workers=ENA_PARALLEL_REQUESTS
    ) as pool:  # a few at a time
        for rows in pool.map(lookup, chunks):
            for row in rows:
                found.update(
                    a
                    for a in (
                        row.get("sample_accession"),
                        row.get("secondary_sample_accession"),
                    )
                    if a
                )
    return sorted(found)


def fetch_ena_data(accession: str, with_assemblies: bool = False) -> ENAData:
    """
    Fetches what the checks need: the study (public, else with the DCC login), its runs from both the Metagenome
    and the ENA portal, and optionally its primary metagenome assemblies. ENA errors become `ENAData.error`.
    """
    from workflows.ena_utils.ena_auth import dcc_auth  # reads the login from config

    data = ENAData(accession)
    study_fields = [ENAStudyFields.STUDY_ACCESSION] + [
        ENAStudyFields[f.upper()] for f in EMG_CONFIG.ena.study_metadata_fields
    ]
    try:
        rows = _get(
            ENAPortalResultType.STUDY,
            _study_query(accession),
            study_fields,
            ENAPortalDataPortal.ENA,
            None,
            limit=10,
        )
        auth = None
        if rows:
            data.access = "public"
        elif dcc_auth is not None:
            data.login_used = True
            rows = _get(
                ENAPortalResultType.STUDY,
                _study_query(accession),
                study_fields,
                ENAPortalDataPortal.ENA,
                dcc_auth,
                limit=10,
            )
            if rows:
                data.access, auth = "private", dcc_auth
        data.study_rows = rows
        if not data.access:
            return data

        run_query = ENAReadRunQuery(study_accession=accession) | ENAReadRunQuery(
            secondary_study_accession=accession
        )
        portals = (ENAPortalDataPortal.METAGENOME, ENAPortalDataPortal.ENA)
        with ThreadPoolExecutor(
            max_workers=len(portals)
        ) as pool:  # both portals at once
            run_lists = pool.map(
                lambda portal: _get(
                    ENAPortalResultType.READ_RUN,
                    run_query,
                    RUN_FIELDS,
                    portal,
                    auth,
                    limit=EMG_CONFIG.ena.portal_max_readruns_to_fetch,
                ),
                portals,
            )
            data.runs_by_portal = dict(zip(portals, run_lists))

        data.samples_found = _indexed_samples(data, auth)

        if with_assemblies:
            # Private records below the study are only visible in the Metagenome portal.
            portal = ENAPortalDataPortal.METAGENOME if auth else ENAPortalDataPortal.ENA
            query = (
                ENAAnalysisQuery(study_accession=accession)
                | ENAAnalysisQuery(secondary_study_accession=accession)
            ) & ENAAnalysisQuery(assembly_type=PRIMARY_METAGENOME_ASSEMBLY_TYPE)
            data.assemblies = len(
                _get(
                    ENAPortalResultType.ANALYSIS,
                    query,
                    [ENAAnalysisFields.ANALYSIS_ACCESSION],
                    portal,
                    auth,
                    limit=0,
                )
            )
    except (
        Exception
    ) as e:  # noqa: BLE001 - shown on the request instead of failing the sync
        logger.warning(f"ENA checks for {accession} failed: {type(e).__name__}")
        if isinstance(e, httpx.TimeoutException):
            data.error = (
                "ENA did not answer in time (it is sometimes slow). Use ↻ to try again."
            )
        else:
            data.error = f"Could not read ENA ({type(e).__name__}). Use ↻ to try again."
    return data


# --- Saving ------------------------------------------------------------------------------------


def _existing_ena_study(data: ENAData) -> Optional[ena.models.Study]:
    """
    The ENA study record for the study ENA returned, if one already exists (the flows create them). Read-only:
    the checks never create or change ENA or MGnify records.
    """
    if not data.access:
        return None
    row = data.study_rows[0]
    accessions = [row.get("study_accession")] + extract_all_accessions(
        row.get("secondary_study_accession") or ""
    )
    for accession in filter(None, accessions):
        found = ena.models.Study.objects.filter(
            Q(accession=accession) | Q(additional_accessions__contains=[accession])
        ).first()
        if found:
            return found
    return None


def run_ena_checks(
    request: AnalysisRequest, fetch: Optional[Callable[..., ENAData]] = None
) -> dict[str, CheckResult]:
    """
    Checks the request's study for each of its analysis types and saves the results on each RequestedAnalysis.
    Also links the ENA and MGnify study records if they already exist (read-only: they are created by the flows) and
    ends a "waiting for ENA" when nothing fails.
    """
    accession = request.study_accession or (
        request.ena_study.accession if request.ena_study_id else ""
    )
    if not accession:
        return {}
    analyses = list(request.requested_analyses.all())
    data = (fetch or fetch_ena_data)(
        accession,
        with_assemblies=any(a.analysis_type == ASSEMBLY_ANALYSIS for a in analyses),
    )
    now = timezone.now()
    results = {a.analysis_type: evaluate(data, a.analysis_type) for a in analyses}

    with transaction.atomic():
        # ENA could not be read: keep the previous results (if any) and say what happened.
        request.ena_error = data.error or ""
        if not data.error:
            for a in analyses:
                a.ena_checks = results[a.analysis_type].as_json()
                a.ena_checked_at = now
                a.save(update_fields=["ena_checks", "ena_checked_at", "updated_at"])

            request.ena_access = data.access or AnalysisRequest.ENAAccess.NOT_FOUND
            ena_study = _existing_ena_study(data)
            if ena_study:
                request.ena_study = ena_study
                if not request.study_id:
                    request.study = Study.objects.filter(ena_study=ena_study).first()
            if (
                request.blocked_on == AnalysisRequest.BlockedOn.ENA
                and results
                and all(r.verdict != FAIL for r in results.values())
            ):
                request.clear_blocked(save=False)
        request.ena_checked_at = now
        request.save()
    return results
