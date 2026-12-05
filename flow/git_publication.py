"""Shared control signal for native Git publication reconciliation."""


class PublicationPending(Exception):
    """The canonical Git ref could not be observed; leave publication open."""
