"""Maker subaccount transfers: fund moves money in, defund back out; nothing moves without yes."""
from backend.nhl.scripts import setup_novig_maker_account as setup


def _run(monkeypatch, direction, answers):
    sent, answers = [], list(answers)
    monkeypatch.setattr("builtins.input", lambda prompt="": answers.pop(0))
    monkeypatch.setattr(setup.rk, "post", lambda kid, key, path, body: sent.append((path, body)) or {"status": "Requested", "transferId": "t1"})
    monkeypatch.setattr(setup, "check_transfer", lambda *a: None)
    setup.fund(("m", None), "sub-1", direction)
    return sent


def test_defund_sends_the_defund_direction(monkeypatch):
    (path, body), = _run(monkeypatch, "defund", ["50", "yes"])
    assert path == "/v3/account/subaccounts/sub-1/transfer"
    assert (body["direction"], body["amount"]) == ("defund", "50.00000") and "-defund-" in body["clientTransferId"]


def test_fund_still_funds_and_no_yes_moves_nothing(monkeypatch):
    assert _run(monkeypatch, "fund", ["200", "yes"])[0][1]["direction"] == "fund"
    assert _run(monkeypatch, "defund", ["50", "no"]) == []
