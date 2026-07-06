"""Tenant context binding.

The current tenant is carried in a :class:`contextvars.ContextVar` so it flows
implicitly through async call stacks (API request handlers, worker runs) without
being threaded through every signature. Repositories read
:func:`current_tenant` to auto-scope queries.
"""
from __future__ import annotations

import contextvars
from dataclasses import dataclass

from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import TenantId

__all__ = ["TenantContext", "bind_tenant", "current_tenant", "unbind_tenant"]


@dataclass(frozen=True, slots=True)
class TenantContext:
    """Immutable value object naming the active tenant."""

    tenant_id: TenantId


_current_tenant: contextvars.ContextVar[TenantContext] = contextvars.ContextVar(
    "vpipe_current_tenant"
)


def bind_tenant(ctx: TenantContext) -> contextvars.Token[TenantContext]:
    """Bind ``ctx`` as the active tenant, returning a token to restore prior state.

    Pass the returned token to :func:`unbind_tenant` (typically in a ``finally``)
    to restore whatever tenant (or absence of one) was active before.
    """
    return _current_tenant.set(ctx)


def current_tenant() -> TenantContext:
    """Return the active :class:`TenantContext`.

    Raises:
        InvariantViolation: if no tenant is bound in the current context.
    """
    try:
        return _current_tenant.get()
    except LookupError as exc:
        raise InvariantViolation("no tenant bound in current context") from exc


def unbind_tenant(token: contextvars.Token[TenantContext]) -> None:
    """Restore the tenant binding captured by ``token`` from :func:`bind_tenant`."""
    _current_tenant.reset(token)
