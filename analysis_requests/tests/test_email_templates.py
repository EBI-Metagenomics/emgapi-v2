import pytest

from analysis_requests.email_templates import TEMPLATES, default_template, render


def test_every_template_renders_and_unknown_values_stay_visible():
    for template_id in TEMPLATES:
        text = render(template_id, {})
        assert text.startswith("Dear [[name]],")
        assert "Kindest Regards," in text and "{" not in text


def test_values_are_filled():
    text = render(
        "confirm-private-amplicon",
        {"name": "A. Researcher", "accession": "PRJEB1", "run_count": 19},
    )
    assert text.startswith("Dear A. Researcher,")
    assert (
        "Study PRJEB1 has now been scheduled for analysis with 19 runs associated."
        in text
    )
    assert "[[" not in text
    finished = render(
        "finished-public", {"name": "A", "accession": "PRJEB1", "mgys": "MGYS00000001"}
    )
    assert "https://www.ebi.ac.uk/metagenomics/studies/MGYS00000001" in finished
    assert "[[number of assemblies]]" in render(
        "assemblies-uploaded", {"name": "A", "tpa_project": "PRJEB2"}
    )


@pytest.mark.parametrize(
    "analysis_type, private, stage, expected",
    [
        ("amplicon", False, "confirm", "confirm-public-amplicon"),
        ("raw_reads", True, "confirm", "confirm-private-rawreads"),
        ("assembly", False, "confirm", "confirm-public-assembly"),
        ("assembly_analysis", True, "confirm", "confirm-private-assembly-analysis"),
        ("assembly", False, "assembled", "assemblies-uploaded"),
        ("amplicon", True, "finished", "finished-private"),
        (None, False, "confirm", "confirm-public-rawreads"),
    ],
)
def test_default_template(analysis_type, private, stage, expected):
    assert default_template(analysis_type, private, stage) == expected
    assert expected in TEMPLATES
