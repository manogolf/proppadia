import pandas as pd

from backend.nhl.scripts import novig_live_maker as live


def _orders():
    base = dict(market_type="SHOTS_ON_GOAL", strike=2.5, margin=0.01, skip_reason="", outcome_id="o", description="A 2.5 SHOTS_ON_GOAL")
    rows = [dict(base, market_id=f"m{i}", side="Under", maker_price=0.6, starts_ts=1000 + i) for i in range(30)]
    rows += [dict(base, market_id="over", side="Over", maker_price=0.4, starts_ts=1),
             dict(base, market_id="m2pt", side="Under", maker_price=0.6, starts_ts=2, margin=0.02),
             dict(base, market_id="sog15", side="Under", maker_price=0.6, starts_ts=3, strike=1.5),
             dict(base, market_id="flag", side="Under", maker_price=0.6, starts_ts=4, skip_reason="unexplained gap")]
    return pd.DataFrame(rows)


def test_select_keeps_line_side_margin_and_cap():
    pick = live.select(_orders(), pd.DataFrame(columns=live.LEDGER_FIELDS))
    assert set(pick.side) == {"Under"} and set(pick.strike) == {2.5} and "flag" not in set(pick.market_id)
    assert pick.stake_usd.sum() <= live.DAILY_CAP_USD and len(pick) == 16   # $6 each, $100 cap
    assert list(pick.market_id[:2]) == ["m0", "m1"] and set(pick.contracts) == {1000}


def test_select_counts_orders_already_sent_and_skips_their_markets():
    sent = pd.DataFrame([{**{k: "" for k in live.LEDGER_FIELDS}, "market_id": "m0", "order_id": "x", "stake_usd": 94.0}])
    pick = live.select(_orders(), sent)
    assert list(pick.market_id) == ["m1"]


def test_order_body_is_post_only_and_expires_at_start():
    row = pd.Series(dict(outcome_id="o1", maker_price=0.655, contracts=1000, starts_ts=10_000))
    b = live.order_body(row, now_ms=4_000)
    assert b["tif"] == "PO" and b["ttl"] == 6_000 and b["price"] == "0.655" and b["qty"] == 1000
    assert set(b) == {"clientId", "outcomeId", "price", "qty", "tif", "ttl"}


def test_ledger_fields_hold_no_key():
    assert not any("key" in f or "signature" in f for f in live.LEDGER_FIELDS)
