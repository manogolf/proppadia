#!/usr/bin/env python3
"""One-time setup, run by the operator: the live maker's Novig subaccount (NHL Backlog P2.116; moves real money).

Novig opens trading subaccounts only through its API, signed by your management key. This script:
1. Opens a subaccount ("proppadia-maker-live") whose trading key is the public half of a keypair YOU generated
   (OpenSSL 3, see below). The private half never enters this repository or this script.
2. Issues a ``trading::read`` key on that subaccount (no orders, no money) from a keypair generated here, and appends
   ``NOVIG_MAKER_SUBACCOUNT_ID``, ``NOVIG_MAKER_READ_KEY_ID`` and ``NOVIG_MAKER_READ_PRIVATE_KEY_B64`` to ``backend/.env``
   (git-ignored), so the pipeline can read the subaccount's fills and settlements.
3. Optionally moves money from your Novig cash wallet into the subaccount: you type the amount and ``yes``.

Before running: pass Novig's identity check (KYC), be outside AZ, MI and NV, and turn off any VPN. Make the trading keypair
with OpenSSL 3 (macOS LibreSSL can't make Ed25519; ``brew install openssl``), somewhere outside the repository:

    $(brew --prefix openssl)/bin/openssl genpkey -algorithm ed25519 -out ~/novig-maker-live.pem
    $(brew --prefix openssl)/bin/openssl pkey -in ~/novig-maker-live.pem -pubout -out ~/novig-maker-live.pub.pem

Save ``novig-maker-live.pem`` in your password manager. Then, from the repository root:

    ./bin/python backend/nhl/scripts/setup_novig_maker_account.py            # open the subaccount, read key, optional funding
    ./bin/python backend/nhl/scripts/setup_novig_maker_account.py --fund     # later top-ups only
    ./bin/python backend/nhl/scripts/setup_novig_maker_account.py --defund   # money back to the cash wallet (best with no orders resting)
    ./bin/python backend/nhl/scripts/setup_novig_maker_account.py --check-transfer <ID>   # status only

The management key is asked for each run (file path, or paste with echo off) and never saved.
"""
from __future__ import annotations

import argparse
import re
import base64
import sys
import time
import uuid
from decimal import Decimal, InvalidOperation
from pathlib import Path

import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key, load_pem_public_key
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import novig_api as nv  # noqa: E402
from backend.nhl.scripts import setup_novig_read_key as rk  # noqa: E402

LABEL = "proppadia-maker-live"


def management_key() -> tuple[str, object]:
    mgmt_id = input("Management key ID (shown next to the key on Novig, like 1a2b3c4d-....-....-....-............): ").strip()
    # Notes apps turn hyphens into other dashes and copies can carry a label or spaces: keep the ID itself.
    found = re.search(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
                      re.sub(r"[‐-―−﹘﹣－]", "-", re.sub(r"\s+", "", mgmt_id)))
    if found:
        mgmt_id = found.group(0).lower()
    else:
        raise SystemExit("That is not a key ID: Novig's key IDs look like 8-4-4-4-12 letters and digits with dashes "
                         f"(not the key's name or the key itself). Received {len(mgmt_id)} characters. Nothing sent.")
    pem = rk.key_pem("Management key")
    try:
        return mgmt_id, load_pem_private_key(pem, None)
    except ValueError:
        raise SystemExit("That is not a readable private key. Run again and press Enter to paste instead.")


WORDS = {"fund": ("from your Novig cash wallet into the maker subaccount", "into subaccount", "Your cash wallet"),
         "defund": ("from the maker subaccount back to your Novig cash wallet", "out of subaccount", "The subaccount")}


def fund(mgmt: tuple[str, object], sub_id: str, direction: str = "fund") -> None:
    """Move money between the cash wallet and the subaccount: ``fund`` in, ``defund`` back out (Novig's two directions)."""
    where, verb, _ = WORDS[direction]
    raw = input(f"Amount to move {where}, in dollars (Enter to skip): ").strip()
    if not raw:
        print("No transfer.")
        return
    try:
        amount = Decimal(raw.lstrip("$"))
    except InvalidOperation:
        raise SystemExit("Not an amount. Nothing moved.")
    if amount <= 0:
        raise SystemExit("Amount must be positive. Nothing moved.")
    if input(f"Move ${amount:.2f} {verb} {LABEL}? Type yes: ").strip() != "yes":
        print("Nothing moved.")
        return
    client_id = f"{LABEL}-{direction}-{uuid.uuid4().hex[:12]}"
    t = rk.post(mgmt[0], mgmt[1], f"/v3/account/subaccounts/{sub_id}/transfer",
                {"direction": direction, "amount": f"{amount:.5f}", "clientTransferId": client_id})
    print(f"Transfer requested ({t.get('status')}, transfer ID {t['transferId']}); checking.")
    check_transfer(mgmt, sub_id, t["transferId"], WORDS[direction][2])


def check_transfer(mgmt: tuple[str, object], sub_id: str, transfer_id: str, source: str = "The wallet it draws from") -> None:
    status = ""
    for _ in range(10):
        path = f"/v3/account/subaccounts/{sub_id}/transfers/{transfer_id}"
        r = requests.get(nv.HOST + path, headers=nv.signed_headers(mgmt[0], mgmt[1], "GET", path), timeout=60)
        status = r.json().get("status") if r.ok else f"HTTP {r.status_code}"
        if status in ("Applied", "Rejected"):
            print(f"Transfer {status}." + (f" {source} held less than the amount." if status == "Rejected" else ""))
            return
        time.sleep(3)
    print(f"Transfer still {status}. Don't resend under a new ID; check the Novig app or contact Novig support.")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--fund", action="store_true", help="top up the existing maker subaccount only")
    ap.add_argument("--defund", action="store_true", help="move money from the maker subaccount back to the cash wallet")
    ap.add_argument("--check-transfer", metavar="TRANSFER_ID", help="status of an earlier transfer (moves nothing)")
    a = ap.parse_args()
    env = dotenv_values(nv.ENV_FILE)
    sub_id = env.get("NOVIG_MAKER_SUBACCOUNT_ID")
    if a.check_transfer:
        if not sub_id:
            raise SystemExit("No maker subaccount in backend/.env yet.")
        check_transfer(management_key(), sub_id, a.check_transfer)
        return 0
    if a.fund or a.defund:
        if not sub_id:
            raise SystemExit("No maker subaccount in backend/.env yet. Run without --fund first.")
        fund(management_key(), sub_id, "defund" if a.defund else "fund")
        return 0
    if sub_id:
        print("backend/.env already has NOVIG_MAKER_SUBACCOUNT_ID; use --fund to add money. Nothing created.")
        return 0
    pub_path = Path(input("Path to your trading PUBLIC key (novig-maker-live.pub.pem): ").strip().strip("'\"")).expanduser()
    pub = pub_path.read_text()
    if "PRIVATE" in pub:
        raise SystemExit("That is a private key. Give the .pub.pem file; the private key stays with you. Nothing created.")
    load_pem_public_key(pub.encode())
    mgmt = management_key()
    sub = rk.post(mgmt[0], mgmt[1], "/v3/account/subaccounts", {"label": LABEL, "publicKey": pub, "algorithm": "Ed25519"})
    reader = Ed25519PrivateKey.generate()
    issued = rk.post(mgmt[0], mgmt[1], f"/v3/account/subaccounts/{sub['keyId']}/keys",
                     {"algorithm": "Ed25519", "name": f"{LABEL}-reader", "publicKey": rk.public_pem(reader), "scope": "trading::read"})
    pem = reader.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    with open(nv.ENV_FILE, "a") as f:
        f.write(f"\n# Novig live maker subaccount {LABEL} (P2.116): its trading key ID, and a trading::read key for fills\n"
                f"NOVIG_MAKER_SUBACCOUNT_ID={sub['keyId']}\nNOVIG_MAKER_READ_KEY_ID={issued['keyId']}\n"
                f"NOVIG_MAKER_READ_PRIVATE_KEY_B64={base64.b64encode(pem).decode()}\n")
    print(f"Subaccount {LABEL} opened. Its trading key ID (needed by the live maker) is saved in backend/.env as "
          "NOVIG_MAKER_SUBACCOUNT_ID; keep it beside the private key in your password manager too.")
    fund(mgmt, sub["keyId"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
