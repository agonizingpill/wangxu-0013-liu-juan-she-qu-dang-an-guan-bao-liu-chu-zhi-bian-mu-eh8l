"""Expose monthly review batches, the one-slot roster, and training versions."""
from datetime import date
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field, StringConstraints

from core.access import allow
from core.db import transaction
from domain.assessments import find_assessment
from domain.accessions import box, Reference
from domain.review_batches import (
    DEFAULT_ROUNDS,
    LATEST_ROUND,
    MAX_BOXES,
    MINIMUM_EVIDENCE,
    POLICIES,
    batch_results,
    create_batch,
    get_batch,
    resume_batch,
)
from domain.training_register import list_versions, version

router = APIRouter(tags=["Review cycles"])

BatchRef = Annotated[str, StringConstraints(strip_whitespace=True, min_length=3, max_length=64)]


class ReviewBatchInput(BaseModel):
    batch_ref: BatchRef
    accessions: list[Reference] = Field(min_length=1, max_length=MAX_BOXES)
    target_month: date | None = None
    rounds: int | None = Field(default=DEFAULT_ROUNDS, ge=1, le=10)
    policy: Annotated[str, StringConstraints(strip_whitespace=True)] = MINIMUM_EVIDENCE

    def model_post_init(self, _context):
        if self.policy not in POLICIES:
            raise ValueError(f"policy must be one of {', '.join(POLICIES)}")


@router.post("/reviews/batches", status_code=202)
def enqueue_review_batch(body: ReviewBatchInput, actor=Depends(allow("operator", "admin"))):
    with transaction() as conn:
        batch, job = create_batch(conn, body, actor["username"])
    return {"batch": batch, "job": job}


@router.get("/reviews/batches/{batch_ref}")
def review_batch_status(batch_ref: str, _actor=Depends(allow())):
    with transaction() as conn:
        return get_batch(conn, batch_ref)


@router.post("/reviews/batches/{batch_ref}/resume", status_code=202)
def resume_review_batch(batch_ref: str, _actor=Depends(allow("operator", "admin"))):
    with transaction() as conn:
        return {"job": resume_batch(conn, batch_ref)}


@router.get("/reviews/batches/{batch_ref}/results")
def review_batch_results(batch_ref: str, _actor=Depends(allow())):
    with transaction() as conn:
        return batch_results(conn, batch_ref)


@router.get("/reviews/roster")
def review_roster(limit: int = Query(300, ge=1, le=500), _actor=Depends(allow())):
    """Current roster: exactly one row per box, regardless of run count."""
    with transaction() as conn:
        slots = conn.execute(
            "SELECT s.*, v.digest AS training_digest FROM catalog_review_slots s "
            "JOIN training_versions v ON v.id=s.training_version_id "
            "ORDER BY s.accession LIMIT %s",
            (limit,),
        ).fetchall()
        return {"slots": slots, "count": len(slots)}


@router.get("/boxes/{accession}/slot")
def box_slot(accession: str, _actor=Depends(allow())):
    with transaction() as conn:
        box(conn, accession)
        slot = conn.execute(
            "SELECT s.*, v.digest AS training_digest FROM catalog_review_slots s "
            "JOIN training_versions v ON v.id=s.training_version_id "
            "WHERE s.accession=%s",
            (accession,),
        ).fetchone()
        if slot is None:
            return {"accession": accession, "slot": None}
        rounds = conn.execute(
            "SELECT a.id AS assessment_id,a.category,a.confidence,a.training_version_id,"
            "v.digest AS training_digest,a.assessed_at "
            "FROM catalog_assessments a JOIN training_versions v ON v.id=a.training_version_id "
            "WHERE a.accession=%s ORDER BY a.id",
            (accession,),
        ).fetchall()
        return {"accession": accession, "slot": slot, "assessments": rounds}


@router.get("/training-versions")
def training_versions(_actor=Depends(allow())):
    with transaction() as conn:
        return {"versions": list_versions(conn)}


@router.get("/training-versions/{version_id}")
def training_version_detail(version_id: int, _actor=Depends(allow())):
    with transaction() as conn:
        return version(conn, version_id)


@router.get("/boxes/{accession}/assessments/{assessment_id}/version")
def assessment_version(accession: str, assessment_id: int, _actor=Depends(allow())):
    with transaction() as conn:
        assessment = find_assessment(conn, accession, assessment_id)
        return version(conn, assessment["training_version_id"])
