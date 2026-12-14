"""Refresh the cached analysis features for all studies."""

from django.core.management.base import BaseCommand

from analyses.models import Study


class Command(BaseCommand):
    """Recalculate study features without a schema migration."""

    help = "Refresh analysis features for all studies."

    def handle(self, *args, **options):
        """Refresh each study's features."""
        for study in Study.objects.iterator():
            study.refresh_features()
