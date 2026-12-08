"""Keep human-verified retention examples separate from model suggestions.

A training version is a frozen, content-addressed snapshot of every verified
example at registration time. Assessment conclusions reference the version id,
so each conclusion follows exactly one complete training version even after
the example table changes.
"""
from collections import Counter
from hashlib import sha256
from json import dumps

from psycopg.types.json import Jsonb
from pydantic import BaseModel, StringConstraints
from typing import Annotated

from core.errors import DomainError
from domain.accessions import CatalogText, Reference
from domain.retention_policy import Retention


class ExampleInput(BaseModel):
    sample_no: Reference
    description: CatalogText
    category: Retention
    source_ref: Annotated[str, StringConstraints(strip_whitespace=True, min_length=3, max_length=96)]


def add_example(conn, body, actor):
    return conn.execute(
        "INSERT INTO retention_examples (sample_no,description,category,source_ref,verified_by) "
        "VALUES (%s,%s,%s,%s,%s) RETURNING *",
        (body.sample_no, body.description, body.category.value, body.source_ref, actor),
    ).fetchone()


def coverage(conn):
    groups = conn.execute(
        "SELECT category,count(*) AS examples FROM retention_examples GROUP BY category ORDER BY category"
    ).fetchall()
    counts = {group["category"]: group["examples"] for group in groups}
    return {category.value: counts.get(category.value, 0) for category in Retention}


def _example_rows(conn):
    rows = conn.execute("SELECT * FROM retention_examples ORDER BY sample_no").fetchall()
    counts = Counter(row["category"] for row in rows)
    if any(counts[category.value] < 3 for category in Retention):
        raise DomainError(409, "Each retention category needs at least three verified examples")
    return rows, counts


def _digest(rows):
    raw = dumps([dict(row) for row in rows], ensure_ascii=False, sort_keys=True,
                separators=(",", ":")).encode()
    return sha256(raw).hexdigest()


def register_version(conn):
    """Return the immutable training version covering the current examples."""
    rows, counts = _example_rows(conn)
    digest = _digest(rows)
    existing = conn.execute(
        "SELECT id FROM training_versions WHERE digest=%s", (digest,),
    ).fetchone()
    if existing is not None:
        return existing["id"], digest, rows
    category_counts = {category.value: counts[category.value] for category in Retention}
    frozen = [dict(row) for row in rows]
    version = conn.execute(
        "INSERT INTO training_versions (digest,example_count,category_counts,examples) "
        "VALUES (%s,%s,%s,%s) RETURNING id",
        (digest, len(rows), Jsonb(category_counts), Jsonb(frozen)),
    ).fetchone()
    return version["id"], digest, rows


def training_snapshot(conn):
    """Legacy callers still receive (rows, digest); the version is registered."""
    _version_id, digest, rows = register_version(conn)
    return rows, digest


def list_versions(conn):
    return conn.execute(
        "SELECT id,digest,example_count,category_counts,registered_at "
        "FROM training_versions ORDER BY id"
    ).fetchall()


def version(conn, version_id):
    row = conn.execute(
        "SELECT * FROM training_versions WHERE id=%s", (version_id,),
    ).fetchone()
    if row is None:
        raise DomainError(404, "Training version not found")
    return row
