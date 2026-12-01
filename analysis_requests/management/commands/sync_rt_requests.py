from django.core.management.base import BaseCommand

from analysis_requests.rt_sync import RestRTSource, sync_queue, sync_ticket


class Command(BaseCommand):
    help = (
        "Reads analysis requests from RT into the database: every open ticket in the requests queue, "
        "or only the given tickets. Read-only towards RT."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--ticket",
            type=int,
            action="append",
            help="Sync only this ticket (repeatable). Creates the request even if it was not found by the queue search.",
        )
        parser.add_argument(
            "--full",
            action="store_true",
            help="Read every open ticket again, also those unchanged in RT since the last sync.",
        )

    def handle(self, *args, ticket=None, full=False, **options):
        source = RestRTSource()
        if ticket:
            for ticket_id in ticket:
                request, outcome = sync_ticket(source, ticket_id)
                self.stdout.write(f"#{ticket_id}: {outcome}")
            return
        result = sync_queue(source, full=full)
        self.stdout.write(
            f"{len(result.created)} created, {len(result.updated)} updated, {len(result.unchanged)} unchanged, "
            f"{len(result.skipped)} not analysis requests, {len(result.failed)} failed"
        )
        if result.failed:
            self.stdout.write(f"Failed tickets: {', '.join(map(str, result.failed))}")
