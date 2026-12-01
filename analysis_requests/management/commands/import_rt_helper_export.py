import json
import sys

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from analysis_requests.rt_helper_import import ExportFormatError, import_export


class Command(BaseCommand):
    help = (
        "Imports the MGnify RT Helper extension's export (Settings → Export tracked tickets): requests, analysis "
        "types, linked Prefect runs and their last states, TPA, finished email, batch progress. Fills only empty "
        "fields, so it can be re-run. Use - to read the file from standard input."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "file", help="Path to the export JSON, or - for standard input."
        )
        parser.add_argument(
            "--sync-rt",
            action="store_true",
            help="Then read each imported ticket from RT (status, owner, conversation). Needs EMG_RT__TOKEN.",
        )

    def handle(self, *args, file, sync_rt=False, **options):
        try:
            data = json.load(sys.stdin if file == "-" else open(file, encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as e:
            raise CommandError(f"Could not read the export: {type(e).__name__}")
        try:
            result = import_export(data)
        except ExportFormatError as e:
            raise CommandError(str(e))

        self.stdout.write(
            f"{len(result.created)} requests created, {len(result.updated)} updated, {result.runs_added} runs linked."
        )
        for reason in result.skipped:
            self.stdout.write(f"Skipped {reason}")

        if sync_rt:
            if not settings.EMG_CONFIG.rt.token:
                raise CommandError("--sync-rt needs an RT token: set EMG_RT__TOKEN.")
            from analysis_requests.rt_sync import RestRTSource, sync_ticket

            source = RestRTSource()
            for ticket_id in result.created + result.updated:
                try:
                    _, outcome = sync_ticket(source, ticket_id)
                    self.stdout.write(f"#{ticket_id}: RT {outcome}")
                except (
                    Exception
                ) as e:  # noqa: BLE001 - one ticket failing does not stop the others
                    self.stdout.write(
                        f"#{ticket_id}: RT sync failed ({type(e).__name__})"
                    )
