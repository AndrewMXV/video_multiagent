"""Tenant bounded-context domain model.

Pure domain: NO SQLAlchemy / infrastructure imports. The tenant is the root of
the tenant-isolation dimension carried by ``tenant_id`` on every other table.
"""
from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from vpipe.core.ids import TenantId


class TenantStatus(StrEnum):
    """Lifecycle state of a tenant."""

    ACTIVE = "active"
    SUSPENDED = "suspended"


class Tenant(BaseModel):
    """A customer tenant. Immutable value read from the control plane."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: TenantId
    name: str
    slug: str
    status: TenantStatus = TenantStatus.ACTIVE
    created_at: datetime
    updated_at: datetime
