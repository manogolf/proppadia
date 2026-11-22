"""NOVIG-V3 signer against Novig's published signing vectors (backend/tests/fixtures/novig_signing_vectors.json,
from https://docs.novig.com/api-reference/spec-files/signing-vectors.json; test keypairs only)."""
import base64
import json
import unittest
from pathlib import Path

from cryptography.hazmat.primitives.serialization import load_pem_private_key

from backend.nhl import novig_api as nv

VECTORS = json.loads((Path(__file__).resolve().parents[2] / "tests/fixtures/novig_signing_vectors.json").read_text())


class SigningVectorsTest(unittest.TestCase):
    def test_every_canonical_string_matches(self):
        for v in VECTORS["vectors"]:
            i = v["input"]
            body = i["body"].encode() if isinstance(i["body"], str) else json.dumps(i["body"]).encode()
            with self.subTest(v["id"]):
                self.assertEqual(nv.canonical_string(str(i["timestamp"]), i["method"], i["path"], i["query"], body),
                                 v["string_to_sign"])

    def test_ed25519_signatures_match(self):
        pairs = VECTORS["keypairs"]
        checked = 0
        for v in VECTORS["vectors"]:
            if v["algorithm"] != "ed25519":
                continue
            key = load_pem_private_key(pairs[v["keypair_id"]]["private_key_pkcs8_pem"].encode(), None)
            i = v["input"]
            body = i["body"].encode() if isinstance(i["body"], str) else json.dumps(i["body"]).encode()
            headers = nv.signed_headers("k", key, i["method"], i["path"], i["query"], body, ts=str(i["timestamp"]))
            with self.subTest(v["id"]):
                self.assertEqual(headers["Novig-Signature"], v["signature"])
            checked += 1
        self.assertGreater(checked, 0)

    def test_p256_signatures_verify(self):
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import ec
        from cryptography.hazmat.primitives.serialization import load_pem_public_key
        pair = next(p for p in VECTORS["keypairs"].values() if p["algorithm"] != "ed25519")
        key = load_pem_private_key(pair["private_key_pkcs8_pem"].encode(), None)
        headers = nv.signed_headers("k", key, "GET", "/v3/keys", "", b"", ts="1755000000000")
        load_pem_public_key(pair["public_key_spki_pem"].encode()).verify(
            base64.b64decode(headers["Novig-Signature"]),
            nv.canonical_string("1755000000000", "GET", "/v3/keys", "", b"").encode(), ec.ECDSA(hashes.SHA256()))

    def test_missing_key_is_a_clear_error(self):
        with self.assertRaises(RuntimeError):
            nv.read_key(Path("tmp/does-not-exist.env"))


if __name__ == "__main__":
    unittest.main()
