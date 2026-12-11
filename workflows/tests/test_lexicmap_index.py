import gzip
import shlex
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from prefect.states import Completed, Failed, Running

from genomes.models import CatalogueGenome, GenomeSearchIndex
from workflows.flows.lexicmap_index import EMG_CONFIG, make_lexicmap_index


@pytest.mark.django_db
@pytest.mark.parametrize(
    ("accession_suffix", "fasta_suffix"),
    [("", ".fna"), (".1", ".fna"), (".1", ".fna.gz")],
)
@pytest.mark.parametrize(
    "publish_state", ["completed", "failed", "running", "missing", "exception"]
)
def test_index_replacement(
    genomes, tmp_path, monkeypatch, publish_state, accession_suffix, fasta_suffix
):
    first_genome = genomes[0]
    first_genome.accession += accession_suffix
    first_genome.save(update_fields=["accession"])
    catalogue = CatalogueGenome.objects.first().catalogue
    previous = GenomeSearchIndex.objects.create(
        catalogue=catalogue,
        backend="lexicmap",
        status="ACTIVE",
        is_active=True,
        artifact_path="old/index.lmi",
    )
    monkeypatch.setattr(EMG_CONFIG.lexicmap, "build_root", str(tmp_path / "build"))
    for accession in catalogue.genomes.values_list("genome__accession", flat=True):
        genome = tmp_path / "website" / accession / "genome"
        genome.mkdir(parents=True)
        opener = gzip.open if fasta_suffix.endswith(".gz") else open
        with opener(genome / f"{accession}{fasta_suffix}", "wt") as handle:
            handle.write(">contig\nACGT\n")

    def job(**kwargs):
        assert kwargs["name"].startswith("Build"), "Publication needs a datamover run"
        command = shlex.split(kwargs["command"])
        output = Path(command[command.index("-O") + 1])
        output.mkdir()
        (output / "info.toml").touch()

    def publish(**kwargs):
        previous.refresh_from_db()
        assert previous.is_active
        if publish_state == "exception":
            raise RuntimeError("Copy failed")
        states = {"completed": Completed(), "failed": Failed(), "running": Running()}
        return SimpleNamespace(id="transfer-run", state=states.get(publish_state))

    publish_fails = publish_state != "completed"
    with (
        patch(
            "workflows.flows.lexicmap_index.run_cluster_job", side_effect=job
        ) as build,
        patch(
            "workflows.flows.lexicmap_index.run_deployment",
            side_effect=publish,
        ) as transfer,
    ):
        if publish_fails:
            with pytest.raises(RuntimeError, match="Copy failed|did not complete"):
                make_lexicmap_index.fn(
                    catalogue_slug=catalogue.pk, results_directory=str(tmp_path)
                )
        else:
            make_lexicmap_index.fn(
                catalogue_slug=catalogue.pk, results_directory=str(tmp_path)
            )
    previous.refresh_from_db()
    index = GenomeSearchIndex.objects.exclude(pk=previous.pk).get()
    build.assert_called_once()
    transfer.assert_called_once_with(
        name="move-data/move_data_deployment",
        parameters={
            "source": f"{tmp_path / 'build' / str(index.pk) / 'index.lmi'}/",
            "target": f"{Path(EMG_CONFIG.lexicmap.publish_root) / index.artifact_path}/",
            "move_command": "rsync -a",
            "make_target": True,
        },
        job_variables={
            "partition": EMG_CONFIG.slurm.datamover_partition,
            "memory": 1,
            "time_limit": 2,
        },
        timeout=7200,
    )
    assert previous.is_active == publish_fails
    assert index.is_active == (not publish_fails)
    assert index.status == ("FAILED" if publish_fails else "ACTIVE")
