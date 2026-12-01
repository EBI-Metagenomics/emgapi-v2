from django.core.management.base import BaseCommand

from analysis_requests.ena_checks import run_ena_checks
from analysis_requests.models import AnalysisRequest
from analysis_requests.rt_sync import OPEN_STATUSES


class Command(BaseCommand):
    help = (
        "Runs the ENA checks for analysis requests: the given tickets, or every request whose RT ticket is open. "
        "Read-only towards ENA; saves the results on the requests."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--ticket", type=int, action="append", help="RT ticket number (repeatable)."
        )

    def handle(self, *args, ticket=None, **options):
        requests = AnalysisRequest.objects.exclude(
            study_accession="", ena_study__isnull=True
        )
        requests = (
            requests.filter(rt_ticket_id__in=ticket)
            if ticket
            else requests.filter(rt_status__in=OPEN_STATUSES)
        )
        for analysis_request in requests:
            results = run_ena_checks(analysis_request)
            summary = ", ".join(
                f"{t}: {r.verdict} ({r.eligible}/{r.total})" for t, r in results.items()
            )
            self.stdout.write(
                f"#{analysis_request.rt_ticket_id} {analysis_request.study_accession}: {summary or 'no analysis type'}"
            )
