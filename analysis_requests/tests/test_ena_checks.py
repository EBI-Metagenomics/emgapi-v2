"""ENA checks. The rule tests are ported from the MGnify RT Helper extension (tests/unit.js); no network."""

import itertools
from unittest.mock import patch

import pytest

from analyses.models import Run, Study
from analysis_requests.ena_checks import (
    ENAData,
    check_import,
    check_runs,
    evaluate,
    experiment_type,
    fastq_layout,
    fetch_ena_data,
    run_ena_checks,
)
from analysis_requests.models import AnalysisRequest
from ena.models import Study as ENAStudy
from workflows.ena_utils.ena_policies import ENALibrarySourcePolicy

_ids = itertools.count(1)


def run(**overrides):
    n = next(_ids)
    return {
        "run_accession": f"ERR{n}",
        "sample_accession": f"SAMEA{n}",
        "fastq_md5": "m1;m2",
        "library_strategy": "WGS",
        "library_source": "METAGENOMIC",
        "library_layout": "PAIRED",
        "instrument_platform": "ILLUMINA",
        "scientific_name": "marine metagenome",
        "fastq_ftp": f"x/ERR{n}_1.fq.gz;x/ERR{n}_2.fq.gz",
        **overrides,
    }


def worst(items):
    rank = {"ok": 0, "info": 0, "warn": 1, "fail": 2}
    top = max(rank[i.level] for i in items)
    return {0: "ok", 1: "warn", 2: "fail"}[top]


def study_data(metagenome, ena=None, access="public", **kw):
    return ENAData(
        "PRJEB1",
        access=access,
        study_rows=[
            {
                "study_accession": "PRJEB1",
                "secondary_study_accession": "ERP1",
                "study_title": "Fake",
            }
        ],
        runs_by_portal={
            "metagenome": metagenome,
            "ena": metagenome if ena is None else ena,
        },
        **kw,
    )


# --- run suitability (checkRuns) ---


def test_clean_shotgun_study_is_ok():
    items, eligible, _ = check_runs([run(), run()], "raw_reads", False)
    assert (worst(items), eligible) == ("ok", 2)
    assert evaluate(study_data([run(), run()]), "raw_reads").verdict == "ok"


def test_host_genomic_data_fails_with_advice_for_public_and_private():
    runs = [
        run(library_source="GENOMIC", scientific_name="Geodia barretti"),
        run(
            library_source="GENOMIC",
            scientific_name="Aplysina aerophoba",
            library_layout="SINGLE",
            instrument_platform="PACBIO_SMRT",
            fastq_ftp="x.fq.gz",
        ),
    ]
    items, eligible, _ = check_runs(runs, "assembly", False)
    assert (worst(items), eligible) == ("fail", 0)
    assert any("override_all_to_metagenomic" in i.text for i in items)
    private_items, _, _ = check_runs(
        [run(library_source="GENOMIC", scientific_name="Homo sapiens")],
        "raw_reads",
        True,
    )
    assert any("ask the submitter" in i.text for i in private_items)
    assert any("Private study" in i.text for i in private_items)


def test_genomic_with_metagenome_name_is_accepted_by_default_policy():
    items, eligible, _ = check_runs(
        [run(library_source="GENOMIC", scientific_name="soil metagenome")],
        "raw_reads",
        False,
    )
    assert (worst(items), eligible) == ("ok", 1)


def test_amplicon_with_other_strategy_suggests_policy():
    items, eligible, suggest = check_runs(
        [run(library_strategy="AMPLICON"), run(library_strategy="OTHER")],
        "amplicon",
        False,
    )
    assert suggest == {"library_strategy_policy": "assume_other_also_matches"}
    assert (eligible, worst(items)) == (2, "warn")


def test_amplicon_study_requested_as_shotgun_fails():
    items, _, _ = check_runs([run(library_strategy="AMPLICON")], "raw_reads", False)
    assert worst(items) == "fail"


def test_mixed_study_warns_and_suggests_the_other_type():
    runs = [run(library_strategy="AMPLICON"), run(), run()]
    items, _, _ = check_runs(runs, "raw_reads", False)
    strategy = next(i for i in items if i.name == "Strategy")
    assert strategy.level == "warn"
    assert "Mixed study: 1 of 3 runs are AMPLICON" in strategy.text
    assert evaluate(study_data(runs), "raw_reads").other_types == ["amplicon"]


def test_mixed_study_counts_only_shotgun_runs_for_assembly():
    # The assembly flow skips AMPLICON runs, so they are not "runs that will be assembled".
    runs = [run(library_strategy="AMPLICON"), run(), run()]
    result = evaluate(study_data(runs), "assembly")
    assert (result.eligible, result.total) == (2, 3)
    skipped = next(i for i in result.items if i.name == "Not assembled")
    assert "1 runs imported but not assembled" in skipped.text


def test_long_read_assembly_suggests_another_assembler():
    items, _, _ = check_runs(
        [run(instrument_platform="OXFORD_NANOPORE")], "assembly", False
    )
    assert any(i.name == "Assembler" and "flye" in i.text for i in items)


# --- emgapi's import rules ---


def test_fastq_rules_match_check_reads_fastq():
    assert fastq_layout({"fastq_ftp": "", "library_layout": "PAIRED"})[0] is False
    assert (
        fastq_layout({"fastq_ftp": "x/ERR1_2.fastq.gz", "library_layout": "SINGLE"})[0]
        is False
    )
    ok, layout, note = fastq_layout(
        {"fastq_ftp": "x/ERR1.fastq.gz", "library_layout": "PAIRED"}
    )
    assert (ok, layout) == (True, "SINGLE") and "single-end" in note
    assert fastq_layout(
        {
            "fastq_ftp": "x/ERR1.fastq.gz;x/ERR1_1.fastq.gz;x/ERR1_2.fastq.gz",
            "library_layout": "PAIRED",
        }
    ) == (True, "PAIRED", None)
    assert (
        fastq_layout({"fastq_ftp": "x/a.fq.gz;x/b.fq.gz", "library_layout": "PAIRED"})[
            0
        ]
        is False
    )


@pytest.mark.django_db
def test_experiment_type_matches_the_run_model(raw_read_run):
    """Every combination gives the same type as Run.set_experiment_type_by_metadata."""
    model_run = Run.objects.first()
    for strategy, source, name, policy in itertools.product(
        ["WGS", "WGA", "RNA-Seq", "AMPLICON", "OTHER"],
        ["METAGENOMIC", "METATRANSCRIPTOMIC", "GENOMIC", "OTHER", "TRANSCRIPTOMIC"],
        ["soil metagenome", "Homo sapiens"],
        list(ENALibrarySourcePolicy),
    ):
        model_run.set_experiment_type_by_metadata(
            strategy, source, name, library_source_policy=policy
        )
        row = {
            "library_strategy": strategy,
            "library_source": source,
            "scientific_name": name,
        }
        assert experiment_type(row, policy) == model_run.experiment_type, (
            strategy,
            source,
            name,
            policy,
        )


def test_import_check_portal_gap_and_skipped_runs():
    mg = [
        run(run_accession="ERR1"),
        run(run_accession="ERR2", library_strategy="AMPLICON"),
        run(run_accession="ERR3", fastq_ftp=""),
    ]
    ena = mg + [
        run(run_accession="ERR4", library_source="GENOMIC", scientific_name="Aplysina")
    ]
    items, runs, portal, analysed = check_import(study_data(mg, ena), "raw_reads")
    assert (analysed, portal, len(runs)) == (1, "metagenome", 3)
    texts = " ".join(i.text for i in items)
    assert "Only 3 of 4 runs are in the Metagenome portal" in texts
    assert "strategy AMPLICON not fetched" in texts
    assert "no FASTQ files" in texts


def test_study_not_found_and_no_runs():
    missing = evaluate(ENAData("PRJEB1", login_used=True), "amplicon")
    assert missing.verdict == "fail" and "consent" in missing.items[0].text
    no_runs = evaluate(study_data([], [], access="private"), "raw_reads")
    assert no_runs.verdict == "fail" and any(
        "Metagenome portal" in i.text for i in no_runs.items
    )
    assembly = evaluate(study_data([], []), "assembly")
    assert any("assembly flow will fail" in i.text for i in assembly.items)


def test_repeated_causes_are_merged():
    runs = [run(fastq_ftp=""), run()]
    result = evaluate(study_data(runs), "raw_reads")
    assert [i.name for i in result.items].count("FASTQ") == 1
    assert not any(
        i.name == "Not imported" and "no FASTQ" in i.text for i in result.items
    )


def test_existing_assemblies():
    assert evaluate(study_data([], assemblies=12), "assembly_analysis").eligible == 12
    none = evaluate(study_data([], assemblies=0), "assembly_analysis")
    assert (
        none.verdict == "fail"
        and "No primary metagenome assemblies" in none.items[-1].text
    )


def test_ena_error_is_reported():
    result = evaluate(
        ENAData("PRJEB1", error="Could not read ENA (ConnectError). Try again later."),
        "amplicon",
    )
    assert result.verdict == "fail" and result.items[0].name == "ENA"


# --- fetching ---


def test_fetch_uses_dcc_login_only_for_private_studies():
    calls = []

    def fake_get(self, auth=None, raise_on_empty=True):
        calls.append((self.result.value, self.data_portals[0].value, auth is not None))
        if self.result.value == "study":
            return [{"study_accession": "PRJEB1"}] if auth else []
        return [run()] if self.data_portals[0].value == "metagenome" else []

    def fake_search(params, auth):
        calls.append((params["result"], params["dataPortal"], auth is not None))
        return []

    with (
        patch("analysis_requests.ena_checks._portal_search", fake_get),
        patch("analysis_requests.ena_checks._search", fake_search),
        patch("workflows.ena_utils.ena_auth.dcc_auth", object()),
    ):
        data = fetch_ena_data("PRJEB1")

    assert (data.access, data.login_used) == ("private", True)
    assert calls[0] == ("study", "ena", False)  # public first, no login
    assert calls[1] == ("study", "ena", True)
    assert {c for c in calls[2:]} == {
        ("read_run", "metagenome", True),
        ("read_run", "ena", True),
        (
            "sample",
            "metagenome",
            True,
        ),  # private samples are only visible in the Metagenome portal
    }
    assert len(data.runs_by_portal["metagenome"]) == 1


def test_fetch_errors_become_a_message():
    def broken(self, auth=None, raise_on_empty=True):
        raise ConnectionError("network down")

    with patch("analysis_requests.ena_checks._portal_search", broken):
        data = fetch_ena_data("PRJEB1")
    assert data.error.startswith("Could not read ENA (ConnectionError)")


# --- saving ---


@pytest.mark.django_db
def test_run_ena_checks_saves_results_and_links_study():
    ena_study = ENAStudy.objects.create(accession="PRJEB1", title="Old title")
    mgnify_study = Study.objects.create(ena_study=ena_study, title="Fake")
    request = AnalysisRequest.objects.create(rt_ticket_id=1, study_accession="PRJEB1")
    amplicon = request.requested_analyses.create(analysis_type="amplicon")
    request.requested_analyses.create(analysis_type="raw_reads")

    runs = [run(library_strategy="AMPLICON"), run()]
    results = run_ena_checks(
        request, fetch=lambda acc, with_assemblies: study_data(runs)
    )

    assert set(results) == {"amplicon", "raw_reads"}
    request.refresh_from_db()
    amplicon.refresh_from_db()
    assert amplicon.ena_checks["eligible"] == 1 and amplicon.ena_checked_at
    assert amplicon.ena_checks["other_types"] == ["raw_reads"]
    assert (request.ena_access, request.ena_study, request.study) == (
        "public",
        ena_study,
        mgnify_study,
    )
    ena_study.refresh_from_db()
    assert ena_study.title == "Old title"  # linked, but never changed by the checks
    assert "ERP1" not in ena_study.additional_accessions


@pytest.mark.django_db
def test_run_ena_checks_creates_no_records():
    request = AnalysisRequest.objects.create(rt_ticket_id=2, study_accession="PRJEB1")
    request.requested_analyses.create(analysis_type="amplicon")

    run_ena_checks(
        request, fetch=lambda acc, with_assemblies: study_data([run()])
    )  # shotgun runs, amplicon requested

    request.refresh_from_db()
    assert (
        request.ena_study is None and request.study is None
    )  # no record yet: the flows create them
    assert not ENAStudy.objects.exists()


@pytest.mark.django_db
def test_existing_ena_study_found_by_secondary_accession():
    ena_study = ENAStudy.objects.create(
        accession="PRJEB1", additional_accessions=["ERP1"], title="Fake"
    )
    request = AnalysisRequest.objects.create(rt_ticket_id=5, study_accession="ERP1")
    request.requested_analyses.create(analysis_type="raw_reads")
    data = study_data([run()])
    data.study_rows = [
        {
            "study_accession": "",
            "secondary_study_accession": "ERP1",
            "study_title": "Fake",
        }
    ]
    run_ena_checks(request, fetch=lambda acc, with_assemblies: data)
    request.refresh_from_db()
    assert request.ena_study == ena_study


@pytest.mark.django_db
def test_not_found_is_recorded():
    request = AnalysisRequest.objects.create(rt_ticket_id=3, study_accession="PRJEB9")
    request.requested_analyses.create(analysis_type="amplicon")
    run_ena_checks(
        request, fetch=lambda acc, with_assemblies: ENAData(acc, login_used=True)
    )
    request.refresh_from_db()
    assert request.ena_access == "not_found" and request.ena_study is None


def test_topic_with_only_information_is_info():
    items, _, _ = check_runs(
        [run(library_source="GENOMIC", scientific_name="soil metagenome")],
        "raw_reads",
        False,
    )
    assert next(i for i in items if i.name == "Source").level == "info"


def test_samples_missing_from_the_ena_index_warn():
    runs = [run(sample_accession="SAMEA1"), run(sample_accession="SAMEA2")]
    missing = check_import(study_data(runs, samples_found=["SAMEA1"]), "raw_reads")[0]
    item = next(i for i in missing if i.name == "Samples")
    assert (
        item.level == "warn"
        and "1 samples are not (yet) in the ENA sample index" in item.text
        and "SAMEA2" in item.text
    )

    found = check_import(
        study_data(runs, samples_found=["SAMEA1", "ERS2", "SAMEA2"]), "raw_reads"
    )[0]
    assert next(i for i in found if i.name == "Samples").level == "ok"

    not_looked_up = check_import(study_data(runs), "raw_reads")[0]
    assert not any(i.name == "Samples" for i in not_looked_up)


def test_fetch_looks_samples_up_in_chunks_of_100():
    queries = []
    runs = [run(sample_accession=f"SAMEA{n}") for n in range(150)]

    def fake_get(self, auth=None, raise_on_empty=True):
        if self.result.value == "study":
            return [{"study_accession": "PRJEB1"}]
        return runs if self.data_portals[0].value == "metagenome" else []

    def fake_search(params, auth):
        queries.append(
            (params["query"].count("sample_accession="), params["dataPortal"])
        )
        return [{"sample_accession": "SAMEA1", "secondary_sample_accession": "ERS1"}]

    with (
        patch("analysis_requests.ena_checks._portal_search", fake_get),
        patch("analysis_requests.ena_checks._search", fake_search),
    ):
        data = fetch_ena_data("PRJEB1")

    assert sorted(queries) == [
        (50, "ena"),
        (100, "ena"),
    ]  # public study: ENA portal, 100 per query
    assert data.samples_found == ["ERS1", "SAMEA1"]


def test_sample_queries_are_flat():
    """ENA rejects emgapi's nested OR queries for 50+ accessions; a flat list works."""
    from analysis_requests.ena_checks import sample_search_params
    from workflows.ena_utils.abstract import ENAPortalDataPortal

    params = sample_search_params(
        ["SAMEA1", "SAMEA2", "SAMEA3"], ENAPortalDataPortal.METAGENOME
    )
    assert (
        params["query"]
        == "sample_accession=SAMEA1 OR sample_accession=SAMEA2 OR sample_accession=SAMEA3"
    )
    assert (params["result"], params["dataPortal"], params["limit"]) == (
        "sample",
        "metagenome",
        0,
    )


def test_search_retries_once_after_a_timeout_and_reports_non_json(monkeypatch):
    import httpx

    from analysis_requests import ena_checks

    calls = []

    class Response:
        status_code = 200

        def __init__(self, text):
            self.text = text

        def json(self):
            import json

            return json.loads(self.text)

    answers = [httpx.ReadTimeout("slow"), Response('[{"study_accession": "PRJEB1"}]')]

    def fake_post(url, data, auth, timeout):
        calls.append((data["dataPortal"], timeout))
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(httpx, "post", fake_post)
    assert ena_checks._search({"dataPortal": "ena"}, None) == [
        {"study_accession": "PRJEB1"}
    ]
    assert calls == [("ena", 120), ("ena", 120)]

    answers.append(
        Response('[\n{"message":"Query: {\\"bool\\": …')
    )  # what ENA sent for a too-deep query
    with pytest.raises(ena_checks.ENAAccessException, match="answered with an error"):
        ena_checks._search({"dataPortal": "ena"}, None)


def test_timeout_message():
    import httpx

    def slow(self, auth=None, raise_on_empty=True):
        raise httpx.ReadTimeout("slow")

    with patch("analysis_requests.ena_checks._portal_search", slow):
        data = fetch_ena_data("PRJEB1")
    assert data.error.startswith("ENA did not answer in time")


@pytest.mark.django_db
def test_failed_attempt_keeps_previous_results():
    request = AnalysisRequest.objects.create(rt_ticket_id=4, study_accession="PRJEB1")
    amplicon = request.requested_analyses.create(analysis_type="amplicon")
    run_ena_checks(
        request,
        fetch=lambda acc, with_assemblies: study_data(
            [run(library_strategy="AMPLICON")]
        ),
    )
    amplicon.refresh_from_db()
    before = amplicon.ena_checks
    assert before["verdict"] == "ok"

    run_ena_checks(
        request,
        fetch=lambda acc, with_assemblies: ENAData(
            acc, error="ENA did not answer in time."
        ),
    )
    amplicon.refresh_from_db()
    request.refresh_from_db()
    assert (
        amplicon.ena_checks == before
    )  # not replaced by "Checks failed · 0 of 0 runs"
    assert (
        request.ena_error == "ENA did not answer in time."
        and request.ena_checked_at is not None
    )

    run_ena_checks(
        request,
        fetch=lambda acc, with_assemblies: study_data(
            [run(library_strategy="AMPLICON")]
        ),
    )
    request.refresh_from_db()
    assert request.ena_error == ""
