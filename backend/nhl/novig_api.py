"""Signed Novig v3 API requests (NOVIG-V3, Ed25519) for read-only research (NHL Backlog P2.65).

The pipeline holds only a ``trading::read`` key on an empty subaccount: it reads the catalog and
market history and cannot place orders or move money. Its ID and private key live in
``backend/.env`` as ``NOVIG_READ_KEY_ID`` and ``NOVIG_READ_PRIVATE_KEY_B64`` (the PKCS#8 PEM,
base64 on one line), written once by ``backend/nhl/scripts/setup_novig_read_key.py``. The
management key never enters the repository.

Signing (https://docs.novig.com/api/signing.md): the canonical string is six lines joined by LF,
``NOVIG-V3``, the millisecond timestamp, the method, the path, the canonical query and the
lowercase hex SHA-256 of the body; the signature is standard base64.
"""
from __future__ import annotations

import base64
import hashlib
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

import requests
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = ROOT / "backend/.env"
HOST = "https://api.novig.com"
ATTEMPTS = 3
UNRESERVED = "-._~"


def canonical_query(raw: str) -> str:
    if not raw:
        return ""
    pairs = []
    for part in raw.split("&"):
        name, _, value = part.partition("=")
        enc = lambda s: quote(unquote(s.replace("+", "%2B")), safe=UNRESERVED)
        pairs.append((enc(name), enc(value)))
    return "&".join(f"{n}={v}" for n, v in sorted(pairs, key=lambda p: (p[0].encode(), p[1].encode())))


def canonical_string(ts: str, method: str, path: str, raw_query: str, body: bytes) -> str:
    return "\n".join(["NOVIG-V3", ts, method.upper(), path, canonical_query(raw_query), hashlib.sha256(body).hexdigest()])


def signed_headers(key_id: str, private_key: Any, method: str, path: str, raw_query: str = "",
                   body: bytes = b"", ts: str | None = None) -> dict[str, str]:
    ts = ts or str(int(time.time() * 1000))
    message = canonical_string(ts, method, path, raw_query, body).encode()
    if isinstance(private_key, ec.EllipticCurvePrivateKey):   # P-256 keys (browsers without Ed25519): DER ECDSA
        signature = private_key.sign(message, ec.ECDSA(hashes.SHA256()))
    else:
        signature = private_key.sign(message)
    headers = {"Novig-Key-Id": key_id, "Novig-Timestamp": ts, "Novig-Signature": base64.b64encode(signature).decode()}
    if body:
        headers["Content-Type"] = "application/json"
    return headers


def read_key(env_file: Path = ENV_FILE) -> tuple[str, Any]:
    values = dotenv_values(env_file)
    key_id, pem_b64 = values.get("NOVIG_READ_KEY_ID"), values.get("NOVIG_READ_PRIVATE_KEY_B64")
    if not key_id or not pem_b64:
        raise RuntimeError("NOVIG_READ_KEY_NOT_CONFIGURED")
    return key_id, load_pem_private_key(base64.b64decode(pem_b64), None)


def get(path: str, params: dict[str, Any] | None = None, *, key: tuple[str, Any] | None = None) -> Any:
    """Signed GET with ordinary retry (a 429 waits for its Retry-After)."""
    key_id, private_key = key or read_key()
    request = requests.Request("GET", HOST + path, params=params).prepare()
    raw_query = request.url.split("?", 1)[1] if "?" in request.url else ""
    error = None
    for attempt in range(ATTEMPTS):
        request.headers.update(signed_headers(key_id, private_key, "GET", path, raw_query))
        try:
            response = requests.Session().send(request, timeout=60)
            if response.status_code == 429:
                time.sleep(min(float(response.headers.get("Retry-After", 5 * (attempt + 1))), 60))
                error = requests.HTTPError("429")
                continue
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            error = exc
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"NOVIG_SIGNED_GET_FAILED:{type(error).__name__}")
