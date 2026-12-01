"""
Email templates for replies to requesters, ported from the MGnify RT Helper extension (`lib/templates.js`, team
templates from Confluence). Values are filled from the request; anything unknown stays as [[...]] so it is obvious
in the reply box before sending.

The two "assembly-analysis" confirmations (analysing existing assemblies, backlog item 2) are new drafts: have the
team review their wording.
"""

from __future__ import annotations

import string
from dataclasses import dataclass
from typing import Optional

SIGNATURE = """Kindest Regards,

MGnify team
European Bioinformatics Institute (EMBL-EBI)
Follow us on Twitter: @MGnifyDB
Support: http://www.ebi.ac.uk/support/metagenomics"""

CITATION = """Thank you for using MGnify. If you find the resource useful, please consider citing us using the following reference:

MGnify analyses in 2027: enhancing the depth and breadth of analyses across metabarcoding, unassembled metagenomes, and assembled datasets. Nucleic Acids Res. doi: https://doi.org/10.1093/nar/gkag1235"""

SUMMARY_FILES = (
    "Please note that summary files are available and are linked from the project page. These aggregate taxonomic "
    "and functional annotations for all runs within a project, providing an overview of the data."
)

PRIVATE_LOGIN = (
    "As the study is marked confidential, you will need to log in to the site (https://www.ebi.ac.uk/metagenomics/) "
    "using your ENA Webin account ID (e.g. Webin-XXXX, not your email) and password to access the results."
)

ASSEMBLY_ESTIMATE = (
    "Once this is complete, we will begin analysis with MGnify. Unfortunately, we cannot give you a precise estimate "
    "for the assembly generation time as this depends on a variety of factors, including sequencing depth, complexity "
    "of the community being sequenced, and access to shared computational resources at EMBL-EBI. However, we will "
    "endeavour to keep you informed of progress throughout the process."
)

# Placeholder -> the name shown as [[name]] when the value is unknown.
PLACEHOLDERS = {
    "name": "name",
    "accession": "accession",
    "run_count": "number of runs",
    "assembly_count": "number of assemblies",
    "tpa_project": "TPA project",
    "mgys": "MGYS",
    "data_type": "data type",
    "extra_runs": "number of runs",
}


@dataclass(frozen=True)
class Template:
    id: str
    group: str
    label: str
    body: str  # str.format placeholders from PLACEHOLDERS
    resolve: bool = False  # the ticket is usually resolved with this reply


def _t(id, group, label, body, resolve=False):
    return Template(id, group, label, body.replace("{SIGNATURE}", SIGNATURE), resolve)


_CONFIRM_RUNS_PRIVATE = """Dear {name},

Many thanks for your {kind} analysis request. Study {accession} has now been scheduled for analysis with {run_count} runs associated. If you plan to submit any more runs to this study, please contact us as soon as possible to let us know.

You will be notified once the results have been uploaded to our website.

{SIGNATURE}"""

_CONFIRM_RUNS_PUBLIC = """Dear {name},

Many thanks for your {kind} analysis request. Study {accession} has now been scheduled for analysis. You will be notified once the results have been uploaded to our website.

{SIGNATURE}"""

TEMPLATES: dict[str, Template] = {
    t.id: t
    for t in [
        # ---- confirmation (request scheduled)
        _t(
            "confirm-private-amplicon",
            "Confirmation — private",
            "Amplicon analysis request",
            _CONFIRM_RUNS_PRIVATE.replace("{kind}", "amplicon"),
        ),
        _t(
            "confirm-private-rawreads",
            "Confirmation — private",
            "Raw-reads analysis request",
            _CONFIRM_RUNS_PRIVATE.replace("{kind}", "raw-reads"),
        ),
        _t(
            "confirm-private-assembly",
            "Confirmation — private",
            "Assembly + analysis request",
            f"""Dear {{name}},

Thank you for your assembly and analysis request. Study {{accession}} has now been scheduled for assembly. If you plan to submit any more runs to this study which need assembly, please contact us as soon as possible to let us know.

{ASSEMBLY_ESTIMATE}

If you have any questions about the assembly and analysis process, please get in touch.

{{SIGNATURE}}""",
        ),
        _t(
            "confirm-private-assembly-analysis",
            "Confirmation — private",
            "Analysis of existing assemblies (draft)",
            """Dear {name},

Thank you for your analysis request. The assemblies of study {accession} are already available in ENA ({assembly_count} assemblies under {tpa_project}), so rather than assembling the reads again, we have scheduled these existing assemblies for analysis with MGnify.

You will be notified once the results have been uploaded to our website.

{SIGNATURE}""",
        ),
        _t(
            "confirm-public-amplicon",
            "Confirmation — public",
            "Amplicon analysis request",
            _CONFIRM_RUNS_PUBLIC.replace("{kind}", "amplicon"),
        ),
        _t(
            "confirm-public-rawreads",
            "Confirmation — public",
            "Raw-reads analysis request",
            _CONFIRM_RUNS_PUBLIC.replace("{kind}", "raw-reads"),
        ),
        _t(
            "confirm-public-assembly",
            "Confirmation — public",
            "Assembly + analysis request",
            f"""Dear {{name}},

Thank you for your assembly and analysis request. Study {{accession}} has now been scheduled for assembly. {ASSEMBLY_ESTIMATE}

If you have any questions about the assembly and analysis process, please get in touch.

{{SIGNATURE}}""",
        ),
        _t(
            "confirm-public-assembly-analysis",
            "Confirmation — public",
            "Analysis of existing assemblies (draft)",
            """Dear {name},

Thank you for your analysis request. The assemblies of study {accession} are already available in ENA ({assembly_count} assemblies under {tpa_project}), so rather than assembling the reads again, we have scheduled these existing assemblies for analysis with MGnify. You will be notified once the results have been uploaded to our website.

{SIGNATURE}""",
        ),
        # ---- progress
        _t(
            "assemblies-uploaded",
            "Progress",
            "Assemblies uploaded to ENA",
            """Dear {name},

We are happy to let you know that we have generated and uploaded {assembly_count} assemblies to ENA under project {tpa_project}. They will be scheduled for assembly analysis as soon as ENA processes and indexes them.

You will be notified once results have been uploaded to our website.

{SIGNATURE}""",
        ),
        # ---- other
        _t(
            "not-suitable",
            "Other",
            "Data not suitable for MGnify analysis",
            """Dear {name},

Thank you for your analysis request and your interest in MGnify.

The MGnify pipelines are designed and optimised to analyse microbiome-derived sequence data (either metabarcoding, metagenomic, metatranscriptomic, or assembled contigs). Unfortunately, study {accession} can not be analysed by MGnify as it represents {data_type} data type, which is not supported by our pipelines.

If you have any questions about supported data types, please get in touch.

{SIGNATURE}""",
        ),
        _t(
            "abs-consent",
            "Other",
            "Complete ABS acknowledgement in Webin",
            """Dear {name},

Thank you for your MGnify request for study {accession}. Before we can go ahead, we need you to complete the Access and Benefit Sharing (ABS) acknowledgement in the ENA Webin portal. Until it is completed, it is impossible to upload any data to your account.

To complete it:

1. Log in to the Webin Submissions Portal (https://www.ebi.ac.uk/ena/submit/webin/) with the Webin account used to submit this study.
2. When the Access and Benefit Sharing (ABS) Acknowledgement dialog appears, tick the box confirming that the data are not subject to restrictions on open sharing and were submitted in line with applicable access and benefit-sharing obligations, in accordance with the EMBL-EBI Terms of Use.
3. Click Save.

Please let us know once this is done.

{SIGNATURE}""",
        ),
        _t(
            "no-reply-close",
            "Other",
            "No reply — closing the ticket",
            """Dear {name},

We have not heard back from you about your request for study {accession}, so we are closing this ticket for now.

If you would still like us to go ahead, simply reply to this email: the ticket will be reopened automatically and we will pick it up from there.

{SIGNATURE}""",
            resolve=True,
        ),
        _t(
            "delay",
            "Other",
            "Internal delays to analysis",
            """Dear {name},

Please accept our sincere apologies for the delay in processing your request.

The timing of your request was unfortunately impacted by a substantial change in our computational infrastructure requiring significant development work to adapt our pipelines and processes. This has resulted in a backlog for requests, and pressure on our shared computational resources.

I am hopeful that we will be able to begin processing your request soon, and will contact you to confirm, as soon as this is the case.

Thank you for your continued patience.

{SIGNATURE}""",
        ),
        # ---- finished
        _t(
            "finished-private",
            "Finished",
            "Analysis finished (private, single study)",
            f"""Dear {{name}},

We are pleased to let you know that your study, {{accession}} ({{mgys}}), has been analysed by MGnify and the results are available via our website.

{PRIVATE_LOGIN}

{SUMMARY_FILES}

{CITATION}

{{SIGNATURE}}""",
        ),
        _t(
            "finished-private-extra-runs",
            "Finished",
            "Extra runs added to study (private)",
            f"""Dear {{name}},

This is to confirm that we've analysed and uploaded another {{extra_runs}} runs of your study, which have been added later on. The results are now available via our website.

{PRIVATE_LOGIN}

{SUMMARY_FILES}

{CITATION}

{{SIGNATURE}}""",
        ),
        _t(
            "finished-public",
            "Finished",
            "Analysis finished (public)",
            f"""Dear {{name}},

We are pleased to let you know that study {{accession}} ({{mgys}}), which you have requested to be analysed by MGnify, is complete and the results are publicly available via our website.

https://www.ebi.ac.uk/metagenomics/studies/{{mgys}}

{CITATION}

{{SIGNATURE}}""",
        ),
    ]
}


class _KeepUnknown(string.Formatter):
    def get_value(self, field_name, args, kwargs):
        value = kwargs.get(field_name)
        if value is None or value == "":
            return f"[[{PLACEHOLDERS.get(field_name, field_name)}]]"
        return str(value)


def render(template_id: str, values: dict) -> str:
    template = TEMPLATES.get(template_id)
    return _KeepUnknown().format(template.body, **values) if template else ""


def default_template(
    analysis_type: Optional[str], is_private: bool, stage: str = "confirm"
) -> str:
    """Template to suggest. stage: "confirm" | "assembled" | "finished"."""
    privacy = "private" if is_private else "public"
    if stage == "finished":
        return f"finished-{privacy}"
    if stage == "assembled":
        return "assemblies-uploaded"
    kind = {
        "amplicon": "amplicon",
        "assembly": "assembly",
        "assembly_analysis": "assembly-analysis",
    }.get(analysis_type or "", "rawreads")
    return f"confirm-{privacy}-{kind}"
