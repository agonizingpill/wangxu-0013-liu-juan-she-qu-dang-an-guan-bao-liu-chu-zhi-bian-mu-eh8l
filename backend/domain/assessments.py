"""Queue inventory-specific catalog assessments and persist reproducible suggestions.

Each calculation appends one immutable conclusion row (its original id stays
queryable forever) and upserts the box's single review slot, so repeated
recalculation can never give a box more than one roster entry.
"""
from psycopg.types.json import Jsonb

from core.errors import DomainError
from core.jobs import enqueue
from domain.accessions import box
from domain.text_model import assess
from domain.training_register import register_version


def queue_assessment(conn, accession):
    box(conn, accession)
    if conn.execute(
        "SELECT 1 FROM disposition_manifest_lines WHERE accession=%s", (accession,),
    ).fetchone():
        raise DomainError(409, "The accession is already on a signed manifest")
    return enqueue(conn, "catalog_retention", {"accession": accession})


def find_assessment(conn, accession, assessment_id):
    row = conn.execute(
        "SELECT * FROM catalog_assessments WHERE accession=%s AND id=%s",
        (accession, assessment_id),
    ).fetchone()
    if row is None:
        raise DomainError(404, "Catalog assessment not found for this box")
    return row


def calculate(conn, accession):
    inventory = box(conn, accession)
    training_version_id, digest, training = register_version(conn)
    result = assess(inventory["description"], training)
    assessment = conn.execute(
        "INSERT INTO catalog_assessments "
        "(accession,category,confidence,scores,training_digest,training_count,matched_terms,"
        " training_version_id) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",
        (accession, result["category"], result["confidence"], Jsonb(result["scores"]),
         digest, len(training), result["matched_terms"], training_version_id),
    ).fetchone()
    # The single-box desk always releases the latest conclusion into the slot.
    conn.execute(
        "INSERT INTO catalog_review_slots "
        "(accession,current_assessment_id,current_category,current_confidence,policy,"
        " training_version_id,rounds_count,updated_at) "
        "VALUES (%s,%s,%s,%s,'latest_round',%s,"
        " (SELECT count(*) FROM catalog_assessments WHERE accession=%s),now()) "
        "ON CONFLICT (accession) DO UPDATE SET "
        "current_assessment_id=EXCLUDED.current_assessment_id,"
        "current_category=EXCLUDED.current_category,"
        "current_confidence=EXCLUDED.current_confidence,"
        "policy=EXCLUDED.policy,"
        "training_version_id=EXCLUDED.training_version_id,"
        "rounds_count=EXCLUDED.rounds_count,"
        "review_batch_id=NULL,updated_at=now()",
        (accession, assessment["id"], result["category"], result["confidence"],
         training_version_id, accession),
    )
    return {**dict(assessment), "accession": accession,
            "training_digest": digest, "training_count": len(training)}
