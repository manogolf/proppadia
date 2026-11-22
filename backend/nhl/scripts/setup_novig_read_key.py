#!/usr/bin/env python3
"""One-time setup, run by the operator: make a read-only Novig key for the pipeline (P2.65).

Uses your management key once, without storing it:
1. Opens an empty subaccount ("proppadia-research") with a fresh trading key. The trading key's
   private half is not saved, so nothing can trade from that subaccount; it holds no money.
2. Issues a ``trading::read`` key on that subaccount (reads the catalog and market history; no
   orders, no money), from a keypair generated here.
3. Appends ``NOVIG_READ_KEY_ID`` and ``NOVIG_READ_PRIVATE_KEY_B64`` to ``backend/.env`` (git-ignored)
   and checks the read key with one signed request. Nothing secret is printed.

Run it yourself, from the repository root, outside any VPN (Novig refuses signed calls from a
VPN and from AZ, MI and NV):

    ./bin/python backend/nhl/scripts/setup_novig_read_key.py

It asks for the management key ID, then for the private key: either the path to a
``novig-api-key-<name>.pem`` file, or (press Enter) paste the key text from your password manager.
A pasted key is read with echo off and never written to disk.
"""
from __future__ import annotations

import base64
import json
import sys
import termios
from pathlib import Path

import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import novig_api as nv  # noqa: E402

LABEL = "proppadia-research"


def public_pem(key: Ed25519PrivateKey) -> str:
    return key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo).decode()


def post(mgmt_id: str, mgmt_key, path: str, payload: dict) -> dict:
    body = json.dumps(payload).encode()
    headers = nv.signed_headers(mgmt_id, mgmt_key, "POST", path, "", body)
    response = requests.post(nv.HOST + path, data=body, headers=headers, timeout=60)
    if response.status_code not in (200, 201):
        raise SystemExit(f"Novig refused {path}: HTTP {response.status_code} {response.text[:300]}")
    return response.json()


def pasted_key_pem() -> bytes:
    """Read a pasted private key with echo off, until the END line or an empty line.

    Accepts the full three-line text or only the long line(s) between BEGIN and END."""
    print("Paste the private key, then press Enter on an empty line (nothing will show):")
    fd = sys.stdin.fileno()
    old = termios.tcgetattr(fd)
    new = termios.tcgetattr(fd)
    new[3] &= ~termios.ECHO
    lines = []
    try:
        termios.tcsetattr(fd, termios.TCSADRAIN, new)
        while True:
            line = sys.stdin.readline()
            text = line.strip()
            if not line or (not text and lines):
                break
            if text and "PRIVATE KEY" not in text:
                lines.append(text)
            if "END" in text and "PRIVATE KEY" in text:
                break
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, old)
    body = "".join("".join(lines).split())
    if not body:
        raise SystemExit("No key text received.")
    wrapped = "\n".join(body[i:i + 64] for i in range(0, len(body), 64))
    print("Key received.")
    return f"-----BEGIN PRIVATE KEY-----\n{wrapped}\n-----END PRIVATE KEY-----\n".encode()


def main() -> int:
    if dotenv_values(nv.ENV_FILE).get("NOVIG_READ_KEY_ID"):
        print("backend/.env already has NOVIG_READ_KEY_ID; nothing to do. Remove both NOVIG_READ_* lines to redo.")
        return 0
    mgmt_id = input("Management key ID (shown next to the key on Novig): ").strip()
    where = input("Path to the management .pem file, or press Enter to paste the key: ").strip().strip("'\"")
    pem = Path(where).expanduser().read_bytes() if where else pasted_key_pem()
    try:
        mgmt_key = load_pem_private_key(pem, None)
    except ValueError:
        raise SystemExit("That is not a readable private key. Copy it again from the password manager.")
    sub = post(mgmt_id, mgmt_key, "/v3/account/subaccounts",
               {"label": LABEL, "publicKey": public_pem(Ed25519PrivateKey.generate()), "algorithm": "Ed25519"})
    reader = Ed25519PrivateKey.generate()
    issued = post(mgmt_id, mgmt_key, f"/v3/account/subaccounts/{sub['keyId']}/keys",
                  {"algorithm": "Ed25519", "name": f"{LABEL}-reader", "publicKey": public_pem(reader), "scope": "trading::read"})
    pem = reader.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    with open(nv.ENV_FILE, "a") as env:
        env.write(f"\n# Novig read-only key (trading::read on empty subaccount {LABEL}; P2.65)\n"
                  f"NOVIG_READ_KEY_ID={issued['keyId']}\nNOVIG_READ_PRIVATE_KEY_B64={base64.b64encode(pem).decode()}\n")
    print(f"Read key saved to backend/.env (scope {issued.get('scope', 'trading::read')}).")
    try:
        check = nv.get("/v3/history/markets", {"limit": 1})
        print(f"History check: OK ({len(check.get('items') or [])} market returned). Done.")
    except RuntimeError as exc:
        print(f"History check failed ({exc}); the key is saved. Tell Claude the message above.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
