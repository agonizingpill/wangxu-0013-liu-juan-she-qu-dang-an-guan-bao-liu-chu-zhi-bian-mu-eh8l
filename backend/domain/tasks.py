"""Run catalog assessments and review batches claimed by the durable worker."""
from core.errors import DomainError
from domain.assessments import calculate
from domain.review_batches import process_batch


def run(conn, kind, payload):
    if kind == "catalog_retention":
        return calculate(conn, payload["accession"])
    if kind == "review_cycle":
        # process_batch opens one short transaction per box itself, so an
        # interrupted worker leaves durable progress and a resume never inserts
        # extra rounds or slots.
        return process_batch(payload["batch_id"])
    raise DomainError(422, "Unknown archive worker job")
