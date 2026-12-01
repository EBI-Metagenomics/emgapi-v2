from django import template
from django.utils.timesince import timesince

register = template.Library()


@register.filter
def ago(value):
    """ "4 days ago" rather than "4 days, 20 hours ago": only the largest unit."""
    if not value:
        return ""
    return f"{timesince(value, depth=1)} ago"
