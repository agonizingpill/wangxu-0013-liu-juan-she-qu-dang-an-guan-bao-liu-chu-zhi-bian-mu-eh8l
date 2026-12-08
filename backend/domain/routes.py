"""Assemble the archive accession, catalog, hold, review, and disposition desks."""
from fastapi import APIRouter

from domain import (
    catalog_routes,
    disposition_routes,
    hold_routes,
    inventory_routes,
    review_routes,
)

router = APIRouter()
for section in (inventory_routes, catalog_routes, review_routes, hold_routes, disposition_routes):
    router.include_router(section.router)
