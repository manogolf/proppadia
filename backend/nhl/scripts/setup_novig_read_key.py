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
import re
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
    if response.status_code not in (200, 201, 202):   # 202: accepted, still processing (transfers)
        raise SystemExit(f"Novig refused {path}: HTTP {response.status_code} {response.text[:300]}")
    return response.json()


def _pkcs8(key) -> bytes:
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())


def pem_from_text(text: str) -> bytes | None:
    """A loadable PKCS#8 PEM from pasted key text, else None. Accepts the full PEM (one or several
    lines), only its base64 body, or a raw Ed25519 key (32-byte seed or 64-byte seed+public) in
    base64, base64url or hex. When the paste holds a BEGIN/END block, only that block is used, so a key ID or a note
    saved beside the key in the password manager is ignored."""
    block = re.search(r"-----BEGIN PRIVATE KEY-----.*?-----END PRIVATE KEY-----", text, re.S)
    if block:
        text = block.group(0)
    elif "-----BEGIN PRIVATE KEY-----" in text:
        return None   # END line not pasted yet; keep reading
    body = "".join(text.replace("-----BEGIN PRIVATE KEY-----", "").replace("-----END PRIVATE KEY-----", "").split())
    if not body:
        return None
    wrapped = "\n".join(body[i:i + 64] for i in range(0, len(body), 64))
    pem = f"-----BEGIN PRIVATE KEY-----\n{wrapped}\n-----END PRIVATE KEY-----\n".encode()
    try:
        load_pem_private_key(pem, None)
        return pem
    except ValueError:
        pass
    for decode in (lambda s: bytes.fromhex(s), lambda s: base64.b64decode(s + "=" * (-len(s) % 4), validate=True),
                   lambda s: base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))):
        try:
            raw = decode(body)
        except ValueError:
            continue
        if len(raw) in (32, 64):
            return _pkcs8(Ed25519PrivateKey.from_private_bytes(raw[:32]))
    return None


def describe(text: str) -> str:
    """Shape of what was pasted, without revealing it: lines, characters, character set."""
    body = "".join(text.split())
    kinds = ("hex" if body and all(c in "0123456789abcdefABCDEF" for c in body) else
             "base64" if body and all(c.isalnum() or c in "+/=-_" for c in body.replace("BEGINPRIVATEKEY", "").replace("ENDPRIVATEKEY", "")) else "other characters")
    return (f"{len([l for l in text.splitlines() if l.strip()])} line(s), {len(body)} characters, {kinds}, "
            f"{'with' if 'PRIVATE KEY' in text else 'without'} BEGIN/END lines")


def read_pasted() -> tuple[str, bytes | None]:
    fd = sys.stdin.fileno()
    old = termios.tcgetattr(fd)
    new = termios.tcgetattr(fd)
    new[3] &= ~termios.ECHO
    text, pem = "", None
    try:
        termios.tcsetattr(fd, termios.TCSADRAIN, new)
        while pem is None:
            line = sys.stdin.readline()
            if not line or (not line.strip() and text.strip()):
                break
            text += line
            pem = pem_from_text(text)
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, old)
    return text, pem


def pasted_key_pem() -> bytes:
    """Read a pasted private key with echo off; stops as soon as the text so far is a complete key
    (or on an empty line). Up to three tries inside the script, so a retry never lands in the shell."""
    for attempt in range(3):
        print("Paste the private key and press Enter (nothing will show):")
        text, pem = read_pasted()
        if pem is not None:
            print("Key received.")
            return pem
        print(f"Not a readable private key. Received: {describe(text)}.")
        if attempt < 2:
            print("Copy it again from the password manager and paste below (or press Control-C to stop).")
    raise SystemExit("Stopped after three tries. Nothing was created at Novig. Send Claude the 'Received:' lines above.")


def key_pem(what: str) -> bytes:
    """Ask for a private key: press Enter to paste it (echo off), or type the path to its .pem file. The answer is not
    shown and never repeated back, so a key pasted at this prompt by mistake never appears on screen."""
    import getpass
    where = getpass.getpass(f"{what}: press Enter to paste the key, or type the path to its .pem file (hidden): ")
    where = where.strip().strip("'\"")
    if not where:
        return pasted_key_pem()
    path = Path(where).expanduser()
    if not path.is_file():
        raise SystemExit("No file at that path (not shown, in case it was a key). Nothing was sent to Novig. "
                         "Run again and press Enter at that prompt to paste the key.")
    return path.read_bytes()


def main() -> int:
    if dotenv_values(nv.ENV_FILE).get("NOVIG_READ_KEY_ID"):
        print("backend/.env already has NOVIG_READ_KEY_ID; nothing to do. Remove both NOVIG_READ_* lines to redo.")
        return 0
    mgmt_id = input("Management key ID (shown next to the key on Novig): ").strip()
    pem = key_pem("Management key")
    try:
        mgmt_key = load_pem_private_key(pem, None)
    except ValueError:
        raise SystemExit("That file is not a readable private key. Run again and press Enter to paste instead.")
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
