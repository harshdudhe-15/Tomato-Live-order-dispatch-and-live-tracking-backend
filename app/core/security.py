from __future__ import annotations

import hashlib
import hmac
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import bcrypt
import jwt
from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError

from app.core.config import get_settings
from app.core.errors import AuthenticationError

_argon2 = PasswordHasher()


def hash_password(password: str) -> str:
    return _argon2.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    if password_hash.startswith("$argon2"):
        try:
            return _argon2.verify(password_hash, password)
        except VerifyMismatchError:
            return False
        except Exception:
            return False
    if password_hash.startswith(("$2a$", "$2b$", "$2y$")):
        try:
            return bcrypt.checkpw(password.encode("utf-8"), password_hash.encode("utf-8"))
        except Exception:
            return False
    return False


def create_access_token(
    subject: str,
    role: str,
    actor_id: str | None = None,
    expires_minutes: int | None = None,
    token_type: str = "access",
    extra_claims: dict[str, Any] | None = None,
) -> str:
    settings = get_settings()
    now = datetime.now(UTC)
    ttl = expires_minutes if expires_minutes is not None else settings.jwt_access_token_expire_minutes
    payload: dict[str, Any] = {
        "sub": str(subject),
        "role": role,
        "actor_id": str(actor_id or subject),
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=ttl)).timestamp()),
        "jti": str(uuid.uuid4()),
        "token_type": token_type,
    }
    if extra_claims:
        payload.update(extra_claims)
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def create_tracking_token(subject: str, role: str, actor_id: str, order_id: str) -> str:
    settings = get_settings()
    return create_access_token(
        subject=subject,
        role=role,
        actor_id=actor_id,
        expires_minutes=settings.tracking_token_expire_minutes,
        token_type="tracking",
        extra_claims={"order_id": str(order_id)},
    )


def decode_token(token: str) -> dict[str, Any]:
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "iat", "exp", "jti"]},
        )
        return payload
    except jwt.ExpiredSignatureError as exc:
        raise AuthenticationError("Token has expired.", code="TOKEN_EXPIRED") from exc
    except jwt.InvalidTokenError as exc:
        raise AuthenticationError("Invalid authentication token.", code="INVALID_TOKEN") from exc


def parse_signature_header(header_value: str) -> tuple[int, list[str]]:
    """Parse X-Signature header in format: t=<unix_seconds>,v1=<hex_sig>."""
    if not header_value or not header_value.strip():
        raise AuthenticationError("Missing X-Signature header.", code="INVALID_SIGNATURE")

    timestamp_str: str | None = None
    signatures: list[str] = []
    for part in header_value.split(","):
        item = part.strip()
        if "=" not in item:
            raise AuthenticationError("Malformed X-Signature header.", code="INVALID_SIGNATURE")
        key, val = item.split("=", 1)
        key = key.strip()
        val = val.strip()
        if key == "t":
            if timestamp_str is not None:
                raise AuthenticationError("Duplicate timestamp in X-Signature.", code="INVALID_SIGNATURE")
            timestamp_str = val
        elif key == "v1" and val:
            signatures.append(val)

    if timestamp_str is None or not signatures:
        raise AuthenticationError("Incomplete X-Signature header.", code="INVALID_SIGNATURE")
    try:
        ts = int(timestamp_str)
    except ValueError as exc:
        raise AuthenticationError("Invalid timestamp in X-Signature.", code="INVALID_SIGNATURE") from exc
    return ts, signatures


def compute_webhook_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    signed_payload = f"{timestamp}.".encode() + raw_body
    return hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()


def verify_webhook_signature(
    header_value: str,
    raw_body: bytes,
    secret: str,
    tolerance_seconds: int,
    future_skew_seconds: int = 60,
    now_ts: int | None = None,
) -> int:
    ts, provided_sigs = parse_signature_header(header_value)
    current = int(datetime.now(UTC).timestamp()) if now_ts is None else now_ts

    if ts > current + future_skew_seconds:
        raise AuthenticationError(
            "Webhook signature timestamp is too far in the future.",
            code="WEBHOOK_TIMESTAMP_FUTURE",
        )
    if current - ts > tolerance_seconds:
        raise AuthenticationError(
            "Webhook signature timestamp is outside the allowed tolerance window.",
            code="WEBHOOK_TIMESTAMP_EXPIRED",
        )

    expected = compute_webhook_signature(secret, ts, raw_body)
    if not any(hmac.compare_digest(expected, sig.lower()) for sig in provided_sigs):
        raise AuthenticationError("Invalid webhook signature.", code="INVALID_SIGNATURE")
    return ts


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
