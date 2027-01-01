"""Gateway profile -> deterministic owner identity after admission."""
from __future__ import annotations

import re

from memory_server.application.contracts import DirectCallerIdentity
from memory_server.gateway_contracts.ports import ProfileSession, RequestContext
from memory_server.transports.http.errors import HttpError

_GATEWAY_PROFILE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}\Z", re.ASCII)
_GATEWAY_PREFIX = "gateway:"


def gateway_owner(profile_id: str) -> str:
    if type(profile_id) is not str or _GATEWAY_PROFILE_ID.fullmatch(profile_id) is None:
        raise ValueError("invalid gateway profile id")
    return _GATEWAY_PREFIX + profile_id


def gateway_caller_identity(ctx: RequestContext, scope: ProfileSession) -> DirectCallerIdentity:
    profile_id = getattr(ctx, "profile_id", None)
    if type(profile_id) is not str:
        raise HttpError("E_VALIDATION")
    try:
        canonical = gateway_owner(profile_id)
    except ValueError:
        raise HttpError("E_VALIDATION") from None
    if profile_id not in getattr(getattr(ctx, "principal", None), "profiles", ()):
        raise HttpError("E_PERMISSION_DENIED")
    bound_id = getattr(getattr(getattr(scope, "binding", None), "profile", None), "id", None)
    if type(bound_id) is not str or bound_id != profile_id:
        raise HttpError("E_VALIDATION")
    return DirectCallerIdentity(canonical)
