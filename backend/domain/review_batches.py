"""Monthly review batches: fixed rounds per box, one slot per box.

Design rules enforced here:

* Re-submitting the same batch reference returns the existing batch and never
  creates extra slots, rounds, or jobs.
* A worker resume processes only boxes still marked pending or left
  in_progress by a crash, so reruns and interrupted runs converge to exactly
  ``rounds`` conclusions per box. The claim, every round, and the slot
  finalization each commit in their own short transaction.
* Every conclusion row in ``catalog_assessments`` is bound to one frozen
  training version; historical conclusions keep their original ids.
* ``catalog_review_slots`` holds exactly one current row per box. The archive
  chooses how conflicting rounds collapse into that row:
  - ``minimum_evidence``: keep the lowest-confidence conclusion on file;
  - ``latest_round``: release the conclusion of the most recent round.
"""
from datetime import date

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from core.config import DATABASE_URL
from core.errors import DomainError
from core.jobs import enqueue
from domain.accessions import box
from domain.text_model import assess
from domain.training_register import register_version

MINIMUM_EVIDENCE = "minimum_evidence"
LATEST_ROUND = "latest_round"
POLICIES = (MINIMUM_EVIDENCE, LATEST_ROUND)
MAX_BOXES = 500
DEFAULT_ROUNDS = 5


def _target_month(value: date | None, conn) -> date:
    if value is not None:
        if value.day != 1:
            raise DomainError(422, "target_month must be the first day of a month")
        return value
    today = conn.execute("SELECT current_date AS today").fetchone()["today"]
    if today.month == 12:
        return date(today.year + 1, 1, 1)
    return date(today.year, today.month + 1, 1)


def create_batch(conn, body, actor):
    """Idempotently create a monthly review batch and enqueue one durable job."""
    accessions = list(dict.fromkeys(body.accessions))
    if not accessions:
        raise DomainError(422, "At least one accession is required")
    if len(accessions) > MAX_BOXES:
        raise DomainError(422, f"A review batch covers at most {MAX_BOXES} boxes")
    rounds = body.rounds if body.rounds is not None else DEFAULT_ROUNDS
    policy = body.policy or MINIMUM_EVIDENCE
    target_month = _target_month(body.target_month, conn)

    # Serialize concurrent submissions sharing one natural key.
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"review-batch:{body.batch_ref}",))
    existing = conn.execute(
        "SELECT * FROM review_batches WHERE batch_ref=%s", (body.batch_ref,),
    ).fetchone()
    if existing is not None:
        job = conn.execute(
            "SELECT id, kind, status FROM jobs "
            "WHERE kind='review_cycle' AND payload->>'batch_id'=%s ORDER BY id LIMIT 1",
            (str(existing["id"]),),
        ).fetchone()
        return existing, job

    signed = [
        row["accession"]
        for row in conn.execute(
            "SELECT accession FROM disposition_manifest_lines WHERE accession = ANY(%s) "
            "ORDER BY accession",
            (accessions,),
        ).fetchall()
    ]
    if signed:
        raise DomainError(409, f"Boxes already handed off stay outside the review roster: {', '.join(signed)}")
    missing = [
        accession for accession in accessions
        if conn.execute("SELECT 1 FROM archive_boxes WHERE accession=%s", (accession,)).fetchone() is None
    ]
    if missing:
        raise DomainError(404, f"Archive box not found: {', '.join(missing)}")

    batch = conn.execute(
        "INSERT INTO review_batches (batch_ref,target_month,rounds,policy,requested_by) "
        "VALUES (%s,%s,%s,%s,%s) RETURNING *",
        (body.batch_ref, target_month, rounds, policy, actor),
    ).fetchone()
    with conn.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO review_batch_boxes (batch_id,accession,position) VALUES (%s,%s,%s)",
            [(batch["id"], accession, position) for position, accession in enumerate(accessions)],
        )
    job = enqueue(conn, "review_cycle", {"batch_id": batch["id"]})
    return batch, job


def _record_round(conn, accession, training_version_id, digest):
    inventory = box(conn, accession)
    version = conn.execute(
        "SELECT examples FROM training_versions WHERE id=%s", (training_version_id,),
    ).fetchone()
    result = assess(inventory["description"], version["examples"])
    return conn.execute(
        "INSERT INTO catalog_assessments "
        "(accession,category,confidence,scores,training_digest,training_count,matched_terms,"
        " training_version_id) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",
        (accession, result["category"], result["confidence"], Jsonb(result["scores"]),
         digest, len(version["examples"]), result["matched_terms"], training_version_id),
    ).fetchone()


def _refresh_slot(conn, batch, accession, chosen, rounds_count):
    conn.execute(
        "INSERT INTO catalog_review_slots "
        "(accession,current_assessment_id,current_category,current_confidence,policy,"
        " training_version_id,review_batch_id,rounds_count,updated_at) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,now()) "
        "ON CONFLICT (accession) DO UPDATE SET "
        "current_assessment_id=EXCLUDED.current_assessment_id,"
        "current_category=EXCLUDED.current_category,"
        "current_confidence=EXCLUDED.current_confidence,"
        "policy=EXCLUDED.policy,"
        "training_version_id=EXCLUDED.training_version_id,"
        "review_batch_id=EXCLUDED.review_batch_id,"
        "rounds_count=EXCLUDED.rounds_count,"
        "updated_at=now()",
        (accession, chosen["id"], chosen["category"], chosen["confidence"], batch["policy"],
         chosen["training_version_id"], batch["id"], rounds_count),
    )


def _claim_box(conn, batch_id):
    """Atomically claim the next box. A box left in_progress by a crashed
    process is reclaimed on resume; its round rows keep the work idempotent."""
    row = conn.execute(
        "UPDATE review_batch_boxes SET status='in_progress' "
        "WHERE (batch_id, accession) IN ( "
        "  SELECT batch_id, accession FROM review_batch_boxes "
        "  WHERE batch_id=%s AND status IN ('pending','in_progress') "
        "  ORDER BY position LIMIT 1 FOR UPDATE SKIP LOCKED) "
        "RETURNING accession",
        (batch_id,),
    ).fetchone()
    return row["accession"] if row else None


def _run_round(conn, batch, accession, round_no):
    """Materialize one round if its row does not already exist."""
    already = conn.execute(
        "SELECT 1 FROM review_batch_rounds "
        "WHERE batch_id=%s AND accession=%s AND round_no=%s",
        (batch["id"], accession, round_no),
    ).fetchone()
    if already is not None:
        return
    # One frozen training version for the whole run; identical snapshots
    # resolve to the same content-addressed version id on every round.
    training_version_id, digest, _rows = register_version(conn)
    assessment = _record_round(conn, accession, training_version_id, digest)
    conn.execute(
        "INSERT INTO review_batch_rounds (batch_id,accession,round_no,assessment_id) "
        "VALUES (%s,%s,%s,%s)",
        (batch["id"], accession, round_no, assessment["id"]),
    )


def _finalize_box(conn, batch, accession):
    """Collapse the box's rounds into its single slot and close the box."""
    rows = conn.execute(
        "SELECT a.* FROM review_batch_rounds r "
        "JOIN catalog_assessments a ON a.id=r.assessment_id "
        "WHERE r.batch_id=%s AND r.accession=%s ORDER BY r.round_no",
        (batch["id"], accession),
    ).fetchall()
    if batch["policy"] == MINIMUM_EVIDENCE:
        # Lowest confidence is retained on file; ties keep the earlier round.
        chosen = min(rows, key=lambda row: (row["confidence"], row["id"]))
    else:
        chosen = max(rows, key=lambda row: row["id"])
    _refresh_slot(conn, batch, accession, chosen, len(rows))
    conn.execute(
        "UPDATE review_batch_boxes SET status='completed', processed_at=now(), "
        "failure_reason=NULL WHERE batch_id=%s AND accession=%s",
        (batch["id"], accession),
    )


def process_batch(batch_id):
    """Process a batch on one connection with one commit per unit of work.

    Reruns and interrupted resumes never insert extra rounds or slots:

    * the claim, every round, and the slot finalization each commit on their
      own, so a killed process leaves durable partial progress while its
      uncommitted round is rolled back by the connection close;
    * a box found in_progress is reclaimed and its existing round rows are
      reused instead of recomputed;
    * the (batch, accession, round_no) primary key makes duplicate rounds
      physically impossible.
    """
    with psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=5) as conn:
        batch = conn.execute("SELECT * FROM review_batches WHERE id=%s", (batch_id,)).fetchone()
        if batch is None:
            raise DomainError(404, "Review batch not found")
        processed = 0
        while True:
            accession = _claim_box(conn, batch_id)
            conn.commit()
            if accession is None:
                break
            try:
                for round_no in range(1, batch["rounds"] + 1):
                    _run_round(conn, batch, accession, round_no)
                    conn.commit()
                _finalize_box(conn, batch, accession)
                conn.commit()
                processed += 1
            except DomainError as exc:
                conn.rollback()
                conn.execute(
                    "UPDATE review_batch_boxes SET status='failed', processed_at=now(), "
                    "failure_reason=%s WHERE batch_id=%s AND accession=%s",
                    (exc.detail, batch_id, accession),
                )
                conn.commit()
        remaining = conn.execute(
            "SELECT count(*) AS open FROM review_batch_boxes "
            "WHERE batch_id=%s AND status IN ('pending','in_progress')", (batch_id,),
        ).fetchone()["open"]
        failures = conn.execute(
            "SELECT count(*) AS failed FROM review_batch_boxes "
            "WHERE batch_id=%s AND status='failed'", (batch_id,),
        ).fetchone()["failed"]
        if remaining == 0:
            conn.execute(
                "UPDATE review_batches SET completed_at=now() WHERE id=%s AND completed_at IS NULL",
                (batch_id,),
            )
            conn.commit()
    return {"batch_id": batch_id, "processed": processed, "pending": remaining, "failed": failures}


def get_batch(conn, batch_ref):
    batch = conn.execute("SELECT * FROM review_batches WHERE batch_ref=%s", (batch_ref,)).fetchone()
    if batch is None:
        raise DomainError(404, "Review batch not found")
    boxes = conn.execute(
        "SELECT accession,status,failure_reason,processed_at FROM review_batch_boxes "
        "WHERE batch_id=%s ORDER BY position", (batch["id"],),
    ).fetchall()
    return {**batch, "boxes": boxes}


def resume_batch(conn, batch_ref):
    """Re-enqueue a batch that still has pending or interrupted boxes.

    Completed boxes and existing rounds are untouched, so the resumed job only
    fills the missing work and can never add slots or duplicate rounds.
    """
    batch = conn.execute("SELECT * FROM review_batches WHERE batch_ref=%s", (batch_ref,)).fetchone()
    if batch is None:
        raise DomainError(404, "Review batch not found")
    open_rows = conn.execute(
        "SELECT count(*) AS open FROM review_batch_boxes "
        "WHERE batch_id=%s AND status IN ('pending','in_progress')", (batch["id"],),
    ).fetchone()["open"]
    if open_rows == 0:
        raise DomainError(409, "Review batch has no unfinished boxes")
    return enqueue(conn, "review_cycle", {"batch_id": batch["id"]})


def batch_results(conn, batch_ref):
    """Full batch read, served from indexed slot/round rows in one round trip."""
    batch = get_batch(conn, batch_ref)
    slots = conn.execute(
        "SELECT s.accession,s.current_assessment_id,s.current_category,s.current_confidence,"
        "s.policy,s.training_version_id,s.rounds_count,s.updated_at,"
        "v.digest AS training_digest "
        "FROM catalog_review_slots s "
        "JOIN training_versions v ON v.id=s.training_version_id "
        "JOIN review_batch_boxes b ON b.batch_id=%s AND b.accession=s.accession "
        "ORDER BY s.accession",
        (batch["id"],),
    ).fetchall()
    rounds = conn.execute(
        "SELECT r.accession,r.round_no,a.id AS assessment_id,a.category,a.confidence,"
        "a.training_version_id,v.digest AS training_digest,a.assessed_at "
        "FROM review_batch_rounds r "
        "JOIN catalog_assessments a ON a.id=r.assessment_id "
        "JOIN training_versions v ON v.id=a.training_version_id "
        "WHERE r.batch_id=%s ORDER BY r.accession,r.round_no",
        (batch["id"],),
    ).fetchall()
    return {**batch, "slots": slots, "rounds": rounds}
