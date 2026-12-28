from __future__ import annotations

import logging
import time
from typing import Any, Dict, Optional, TypedDict

from azure.durable_functions import Blueprint
from libs.data import register_binding, from_bind
import os
from sqlalchemy import select, update
from sqlalchemy.orm import Session

bp = Blueprint()


class AudiencePayload(TypedDict):
    id: str
    count: int


class Ingress(TypedDict):
    audience: AudiencePayload


def _parse_ingress(ingress: Dict[str, Any]) -> Ingress:
    """
    Validate and normalize the incoming payload.

    Raises a ValueError with a deterministic message if the payload
    is malformed. Durable orchestrators may replay activities,
    so raising deterministic errors helps avoid non-determinism.
    """
    if not isinstance(ingress, dict):
        raise ValueError("Ingress must be a dict with an 'audience' field.")

    audience = ingress.get("audience")
    if not isinstance(audience, dict):
        raise ValueError("Ingress must include an 'audience' object.")

    audience_id = audience.get("id")
    if not isinstance(audience_id, str) or not audience_id:
        raise ValueError("audience.id must be a non-empty string.")

    count = audience.get("count")
    if not isinstance(count, int):
        # Be strict and deterministic about types; do not coerce.
        raise ValueError("audience.count must be an integer.")

    return {"audience": {"id": audience_id, "count": count}}


def _register_keystone_binding() -> None:
    connection_url = os.getenv("DATABIND_SQL_KEYSTONE")
    if not connection_url:
        raise RuntimeError(
            "DATABIND_SQL_KEYSTONE environment variable is not configured."
        )

    register_binding(
        "keystone",
        "Structured",
        "sql",
        url=connection_url,
        schemas=["keystone"],
        pool_size=1000,
        max_overflow=100,
    )


def _initialize_keystone(max_retries: int = 5, delay: float = 1.0):
    for attempt in range(max_retries + 1):
        provider = from_bind("keystone")
        models = getattr(provider, "models", None) if provider is not None else None
        keystone_models = models.get("keystone") if models is not None else None
        Audience = keystone_models.get("Audience") if keystone_models is not None else None

        if provider is None:
            failure = "Keystone provider is None."
        elif models is None:
            failure = "Keystone provider.models is None."
        elif keystone_models is None:
            failure = f"Keystone schema was not found. Available schemas: {list(models.keys())}"
        elif Audience is None:
            failure = f"Audience model was not found. Available models: {list(keystone_models.keys())}"
        else:
            return provider, Audience

        if attempt == max_retries:
            raise RuntimeError(
                f"Keystone initialization failed after {attempt + 1} attempts: {failure}"
            )

        logging.warning(
            "Keystone initialization failed: %s | retry=%s/%s",
            failure, attempt + 1, max_retries,
        )
        time.sleep(delay)
        _register_keystone_binding()


def _initialize_session(provider, max_retries: int = 5, delay: float = 1.0) -> Session:
    for attempt in range(max_retries + 1):
        session = provider.connect()
        if session is not None:
            return session

        if attempt == max_retries:
            raise RuntimeError(
                f"Keystone session initialization failed after {attempt + 1} attempts."
            )

        logging.warning(
            "Keystone session is None | retry=%s/%s", attempt + 1, max_retries,
        )
        time.sleep(delay)


@bp.activity_trigger(input_name="ingress")
def activity_esquireAudiencesBuilder_putAudience(ingress: Dict[str, Any]) -> Dict[str, Any]:
    """
    Idempotently update the audience's lastDeviceCount.

    This activity is written to be *idempotent* and *deterministic*:
    - If the audience does not exist, **no-op** and return a stable result.
    - If the value is already equal to the requested count, **no-op** and return `changed=False`.
    - If the value is different, perform a single conditional UPDATE and return `changed=True`.

    Returns a stable, serializable result so replays/duplicates from Durable Functions
    produce the same observable output for the same input and DB state.

    Parameters
    ----------
    ingress : dict
        {
          "audience": {
            "id": str,
            "count": int
          }
        }

    Returns
    -------
    dict
        {
          "audienceId": str,
          "previousCount": Optional[int],
          "newCount": Optional[int],
          "changed": bool,
          "status": "updated" | "unchanged" | "not_found"
        }
    """
    payload: Ingress = _parse_ingress(ingress)

    provider, Audience = _initialize_keystone()
    session: Session = _initialize_session(provider)
    try:
        with session.begin():
            # Read current value deterministically
            current: Optional[int] = session.execute(
                select(Audience.lastDeviceCount).where(Audience.id == payload["audience"]["id"])
            ).scalar_one_or_none()

            if current is None:
                # Audience record not found; no side-effect => idempotent no-op
                result = {
                    "audienceId": payload["audience"]["id"],
                    "previousCount": None,
                    "newCount": None,
                    "changed": False,
                    "status": "not_found",
                }
                # Deterministic log message (no timestamps/randomness)
                logging.info(
                    "Audience lastDeviceCount update skipped: audience not found | audienceId=%s",
                    payload["audience"]["id"],
                )
                return result

            new_count = payload["audience"]["count"]

            if current == new_count:
                # Already at desired state; no-op => idempotent
                result = {
                    "audienceId": payload["audience"]["id"],
                    "previousCount": current,
                    "newCount": current,
                    "changed": False,
                    "status": "unchanged",
                }
                logging.info(
                    "Audience lastDeviceCount unchanged | audienceId=%s | count=%s",
                    payload["audience"]["id"],
                    current,
                )
                return result

            # Apply deterministic state transition: set to the provided value
            stmt = (
                update(Audience)
                .where(Audience.id == payload["audience"]["id"])
                .values(lastDeviceCount=new_count)
            )
            session.execute(stmt)

            result = {
                "audienceId": payload["audience"]["id"],
                "previousCount": current,
                "newCount": new_count,
                "changed": True,
                "status": "updated",
            }
            logging.info(
                "Audience lastDeviceCount updated | audienceId=%s | previousCount=%s | newCount=%s",
                payload["audience"]["id"],
                current,
                new_count,
            )
            return result
    finally:
        # Ensure resources are cleaned up deterministically on all paths
        session.close()
