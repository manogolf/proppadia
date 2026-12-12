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
    pick = live.select(_orders(), pd.DataFrame(columns=live.LEDGER_FIELDS), cap=100.0)
    assert set(pick.side) == {"Under"} and set(pick.strike) == {2.5} and "flag" not in set(pick.market_id)
    assert pick.stake_usd.sum() <= 100.0 and len(pick) == 16   # $6 each, $100 cap
    assert list(pick.market_id[:2]) == ["m0", "m1"] and set(pick.contracts) == {1000}


def test_select_counts_orders_already_sent_and_skips_their_markets():
    sent = pd.DataFrame([{**{k: "" for k in live.LEDGER_FIELDS}, "market_id": "m0", "order_id": "x", "stake_usd": 94.0}])
    pick = live.select(_orders(), sent, cap=100.0)
    assert list(pick.market_id) == ["m1"]


def test_order_body_is_post_only_and_expires_30_minutes_before_start():
    row = pd.Series(dict(outcome_id="o1", maker_price=0.655, contracts=1000, starts_ts=5 * 3600_000))
    b = live.order_body(row, now_ms=3600_000)
    assert b["tif"] == "PO" and b["ttl"] == int(3.5 * 3600_000) and b["price"] == "0.655" and b["qty"] == 1000
    assert set(b) == {"clientId", "outcomeId", "price", "qty", "tif", "ttl"}


def test_ledger_fields_hold_no_key():
    assert not any("key" in f or "signature" in f for f in live.LEDGER_FIELDS)


H = 3600_000


def test_due_events_window_and_already_done():
    ev = [dict(eventId=k, startsTs=t) for k, t in [("soon", 30 * 60_000), ("due", 3 * H), ("edge", int(4.5 * H)), ("later", 6 * H), ("sent", 2 * H)]]
    assert live.due_events(ev, 0, {"sent"}) == {"due", "edge"}


def test_approve_day_sends_each_game_once_when_due(monkeypatch, tmp_path):
    """Simulated day: two games; the loop sends each game's order once it is 4.5h out, never twice, then stops."""
    clock = {"ms": 0}
    events = [dict(eventId="g1", startsTs=6 * H, description="A @ B"), dict(eventId="g2", startsTs=8 * H, description="C @ D")]
    sent_bodies, priced = [], []

    def orders_for(slate, evs, now, only_events=None):
        priced.append(set(only_events))
        rows = [dict(event_id=e, market_id=f"m_{e}", outcome_id=f"o_{e}", market_type="SHOTS_ON_GOAL", strike=2.5, side="Under",
                     margin=0.01, maker_price=0.6, starts_ts=next(x["startsTs"] for x in events if x["eventId"] == e),
                     description=f"P {e}", skip_reason="", watch_run="", fair_over=0.39, american=-150) for e in only_events]
        return pd.DataFrame(rows)

    def fake_send(host, key, body):
        sent_bodies.append(body)
        return 201, f"id{len(sent_bodies)}", ""

    def tick(seconds):
        clock["ms"] += int(seconds * 1000)

    monkeypatch.setattr(live, "OUT", tmp_path)
    monkeypatch.setattr(live, "slate_events", lambda d: events)
    monkeypatch.setattr(live, "current_orders", orders_for)
    monkeypatch.setattr(live, "send", fake_send)
    monkeypatch.setattr(live, "pasted_key", lambda: ("kid", object()))
    monkeypatch.setattr(live, "check_key", lambda host, key: None)
    monkeypatch.setattr(live.subprocess, "Popen", lambda *a, **k: type("P", (), {"terminate": lambda self: None})())
    monkeypatch.setattr(live.time, "time", lambda: clock["ms"] / 1000)
    monkeypatch.setattr(live.time, "sleep", tick)
    monkeypatch.setattr("builtins.input", lambda prompt="": "yes")
    assert live.approve_day("2026-12-04", "paper", "host") == 0
    assert [b["outcomeId"] for b in sent_bodies] == ["o_g1", "o_g2"]
    assert all(b["tif"] == "PO" for b in sent_bodies)
    # each sent when about 4.5h out (first poll at or after that time), never inside 1h
    ttl_h = [b["ttl"] / H for b in sent_bodies]
    assert all(3.9 <= t <= 4.0 for t in ttl_h), ttl_h
    assert priced == [{"g1"}, {"g2"}]
    ledger = pd.read_csv(live.ledger_path("2026-12-04"), keep_default_na=False)
    assert list(ledger.order_id) == ["id1", "id2"] and set(ledger.environment) == {"paper"}


def test_approve_day_declined_sends_nothing(monkeypatch, tmp_path):
    monkeypatch.setattr(live, "OUT", tmp_path)
    monkeypatch.setattr(live, "slate_events", lambda d: [dict(eventId="g1", startsTs=int(live.time.time() * 1000) + 6 * H)])
    monkeypatch.setattr("builtins.input", lambda prompt="": "no")
    monkeypatch.setattr(live, "pasted_key", lambda: (_ for _ in ()).throw(AssertionError("key asked")))
    assert live.approve_day("2026-12-04", "live", "host") == 0
    assert not live.ledger_path("2026-12-04").exists()


def test_select_gives_each_game_25_dollars():
    o = _orders()
    o["event_id"] = ["g1"] * 15 + ["g2"] * 15 + ["g1"] * 4        # 30 Unders over two games, $6 each
    pick = live.select(o, pd.DataFrame(columns=live.LEDGER_FIELDS), cap=live.day_cap([{}] * 12), per_game=live.game_share([{}] * 12))   # $25 a game
    assert pick.groupby("event_id").stake_usd.sum().to_dict() == {"g1": 24.0, "g2": 24.0}
    sent = pd.DataFrame([{**{k: "" for k in live.LEDGER_FIELDS}, "event_id": "g1", "market_id": "x", "order_id": "x", "stake_usd": 20.0}])
    pick = live.select(o, sent, per_game=25.0)
    assert pick.groupby("event_id").stake_usd.sum().to_dict() == {"g2": 24.0}    # g1 has $5 left, below one $6 order


def test_balance_reads_the_subaccount_with_the_read_key(monkeypatch):
    import base64
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    pem = Ed25519PrivateKey.generate().private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                                     serialization.NoEncryption())
    env = {"NOVIG_MAKER_SUBACCOUNT_ID": "sub-1", "NOVIG_MAKER_READ_KEY_ID": "read-1",
           "NOVIG_MAKER_READ_PRIVATE_KEY_B64": base64.b64encode(pem).decode()}
    monkeypatch.setattr("dotenv.dotenv_values", lambda *a, **k: env)
    seen = []

    class R:
        def __init__(self, body): self.body = body
        def raise_for_status(self): pass
        def json(self): return self.body

    def fake_get(url, headers, timeout):
        seen.append((url, headers["Novig-Key-Id"]))
        return R({"keyId": "sub-1", "balance": "106.26910"} if url.endswith("/balance") else {"seq": 1, "positions": [{}]})
    monkeypatch.setattr(live.requests, "get", fake_get)
    assert live.balance() == {"balance_usd": 106.2691, "open_positions": 1}
    assert seen[0] == (live.LIVE_HOST + "/v3/account/subaccounts/sub-1/balance", "read-1")


def test_day_cap_grows_with_the_slate():
    assert (live.game_share([{}] * 12), live.day_cap([{}] * 12), live.day_cap([{}] * 3)) == (25.0, 300.0, 75.0)


def test_restart_tops_up_games_sent_under_a_smaller_share(monkeypatch, tmp_path):
    """12-05: a game with one $5 order from the $8.33 share is priced again after a restart; a game at $25 is not."""
    clock = {"ms": 3 * H}
    events = [dict(eventId="g1", startsTs=6 * H, description="A @ B"), dict(eventId="g2", startsTs=6 * H, description="C @ D")]
    monkeypatch.setattr(live, "OUT", tmp_path)
    path = live.ledger_path("2026-12-05")
    path.parent.mkdir(parents=True)
    pd.DataFrame([{**{k: "" for k in live.LEDGER_FIELDS}, "event_id": e, "market_id": f"old_{e}", "order_id": "x", "environment": "live",
                   "stake_usd": st} for e, st in (("g1", 5.0), ("g2", 25.0))]).to_csv(path, index=False, columns=live.LEDGER_FIELDS)
    priced = []

    def orders_for(slate, evs, now, only_events=None):
        priced.append(set(only_events))
        return pd.DataFrame([dict(event_id=e, market_id=f"m{i}_{e}", outcome_id="o", market_type="SHOTS_ON_GOAL", strike=2.5,
                                  side="Under", margin=0.01, maker_price=0.6, starts_ts=6 * H, description="P", skip_reason="",
                                  watch_run="", fair_over=0.39, american=-150) for e in only_events for i in range(5)])
    monkeypatch.setattr(live, "slate_events", lambda d: events)
    monkeypatch.setattr(live, "current_orders", orders_for)
    monkeypatch.setattr(live, "send", lambda host, key, body: (201, "new", ""))
    monkeypatch.setattr(live, "pasted_key", lambda: ("kid", object()))
    monkeypatch.setattr(live, "check_key", lambda host, key: None)
    monkeypatch.setattr(live.subprocess, "Popen", lambda *a, **k: type("P", (), {"terminate": lambda self: None})())
    monkeypatch.setattr(live.time, "time", lambda: clock["ms"] / 1000)
    monkeypatch.setattr(live.time, "sleep", lambda s: clock.__setitem__("ms", clock["ms"] + int(s * 1000)))
    monkeypatch.setattr("builtins.input", lambda prompt="": "yes")
    assert live.approve_day("2026-12-05", "live", "host") == 0
    assert priced == [{"g1"}]
    ledger = pd.read_csv(path, keep_default_na=False)
    assert ledger[ledger.event_id.eq("g1")].stake_usd.astype(float).sum() == 23.0   # $5 + three $6 orders, within $25


def test_an_older_ledger_gains_the_model_columns_before_appending(monkeypatch, tmp_path):
    """12-07: the 12-05/12-06 ledgers predate model_p/model_edge; sending keeps their rows and adds the columns."""
    monkeypatch.setattr(live, "OUT", tmp_path)
    path = live.ledger_path("2026-12-07")
    path.parent.mkdir(parents=True)
    old = [f for f in live.LEDGER_FIELDS if f not in live.paper.MODEL_FIELDS]
    pd.DataFrame([{**{k: "" for k in old}, "order_id": "old", "starts_ts": 10**15}]).to_csv(path, index=False, columns=old)
    row = {**{k: "" for k in live.LEDGER_FIELDS}, "market_id": "m", "outcome_id": "o", "maker_price": 0.6, "starts_ts": 10**15,
           "model_p": 0.64, "model_edge": 0.04, "model_file": "f.csv"}
    monkeypatch.setattr(live, "send", lambda host, key, body: (201, "new", ""))
    monkeypatch.setattr(live, "order_body", lambda row, now_ms: {"ttl": 1, "clientId": "c"})
    assert live.send_orders(pd.DataFrame([row]), "host", ("k", None), "2026-12-07", "live")
    ledger = pd.read_csv(path, keep_default_na=False)
    assert list(ledger.columns) == live.LEDGER_FIELDS and list(ledger.order_id) == ["old", "new"]
    assert ledger.model_edge.tolist() == ["", "0.04"]


def _sent_ledger(path, rows):
    import csv
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=live.LEDGER_FIELDS)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in live.LEDGER_FIELDS})


def test_reconcile_grades_fills_and_keeps_running_totals(monkeypatch, tmp_path):
    monkeypatch.setattr(live, "OUT", tmp_path / "live_maker")
    monkeypatch.setattr(live.books, "OUT", tmp_path)          # no saved market history: every market looked up
    base = dict(environment="live", market_type="SHOTS_ON_GOAL", strike="2.5", side="Under", contracts="1000", payout_usd="10")
    _sent_ledger(live.ledger_path("2026-12-04"), [
        dict(base, slate_date="2026-12-04", market_id="m1", outcome_id="o1", order_id="A", maker_price="0.40", stake_usd="4.00"),
        dict(base, slate_date="2026-12-04", market_id="m2", outcome_id="o2", order_id="B", maker_price="0.60", stake_usd="6.00"),
        dict(base, slate_date="2026-12-04", market_id="m3", outcome_id="o3", order_id="", maker_price="0.55", stake_usd="5.50",
             error="REFUSED")])
    _sent_ledger(live.ledger_path("2026-12-05"), [
        dict(base, slate_date="2026-12-05", market_id="m4", outcome_id="o4", order_id="C", maker_price="0.50", stake_usd="5.00"),
        dict(base, slate_date="2026-12-05", market_id="m5", outcome_id="o5", order_id="D", maker_price="0.45", stake_usd="4.50"),
        dict(base, slate_date="2026-12-05", market_id="m6", outcome_id="o6", order_id="E", maker_price="0.70", stake_usd="7.00")])
    fills = pd.DataFrame([dict(orderId="A", qty=600, cost=2.40, ts=1), dict(orderId="A", qty=400, cost=1.60, ts=2),
                          dict(orderId="B", qty=1000, cost=6.00, ts=3), dict(orderId="C", qty=1000, cost=5.00, ts=4),
                          dict(orderId="D", qty=1000, cost=4.50, ts=5)])
    settled = {"m1": "LOSS", "m2": "WIN", "m4": "0.439", "m5": None, "m6": "WIN"}
    lookup = lambda mid: {"status": "SETTLED" if settled[mid] else "OPEN", "outcomes": [{"outcomeId": "o" + mid[1:], "status": settled[mid]}]}
    s = live.reconcile(fills=fills, lookup=lookup)
    g = pd.read_csv(live.ledger_path("2026-12-04").with_name("graded.csv"))
    assert list(g.order_id) == ["A", "B"]                                  # refused orders are not graded
    assert g.filled_contracts.tolist() == [1000, 1000] and g.fill_count.tolist() == [2, 1]
    assert g.profit_usd.tolist() == [-4.0, 4.0]
    g5 = pd.read_csv(live.ledger_path("2026-12-05").with_name("graded.csv"))
    assert g5.set_index("order_id").profit_usd.round(2).to_dict()["C"] == -0.61   # void at Novig's settled value
    assert pd.isna(g5.set_index("order_id").profit_usd["D"])                      # unsettled
    assert g5.set_index("order_id").profit_usd["E"] == 0                          # not filled
    s = s.set_index("slate_date")
    assert s.loc["2026-12-04", "staked_usd"] == 10.0 and s.loc["2026-12-04", "profit_usd"] == 0.0
    assert s.loc["2026-12-04", "high_shooter_fills"] == 1 and s.loc["2026-12-04", "high_shooter_profit_usd"] == -4.0
    assert s.loc["2026-12-05", "unsettled_fills"] == 1 and s.loc["2026-12-05", "void"] == 1
    assert s.loc["2026-12-05", "running_profit_usd"] == -0.61 and s.loc["2026-12-05", "running_staked_usd"] == 15.0
    assert (live.OUT / "season=2026" / "summary.csv").is_file()


def _skip_orders():
    return pd.DataFrame({
        "description": ["Aaa Bbb 2.5 SHOTS_ON_GOAL", "Ccc Ddd 2.5 SHOTS_ON_GOAL", "Eee Fff 2.5 SHOTS_ON_GOAL",
                        "Ggg Hhh 2.5 SHOTS_ON_GOAL", "Iii Jjj 2.5 SHOTS_ON_GOAL"],
        "maker_price": [0.55, 0.45, 0.45, 0.45, 0.60],
        "model_edge": [-0.01, 0.02, 0.02, None, 0.03],
        "skip_reason": ["", "", "", "", "unexplained gap"],
    })


def test_live_skips_model_against_and_high_shooter_vs_weak_defense():
    from backend.nhl import novig_paper_maker as paper
    opp = {}
    for name, sa in [("Aaa Bbb", 30.0), ("Ccc Ddd", 31.0), ("Eee Fff", 24.0), ("Ggg Hhh", 32.0), ("Iii Jjj", 25.0)]:
        full, short = paper._model_keys(name)
        opp[full], opp["~" + short] = sa, sa
    got = live.live_skips(_skip_orders(), opp, rules=live.ALL_LIVE_RULES)
    # model against; high shooter vs a defense at/above the median (30.0); high shooter vs a stingy defense kept;
    # no model price but a high shooter vs weak D still skipped; an existing paper reason is kept
    assert got == [live.SKIP_MODEL_AGAINST, live.SKIP_HIGH_SHOOTER_WEAK_D, "", live.SKIP_HIGH_SHOOTER_WEAK_D, "unexplained gap"]


def test_live_skips_without_opponent_data_only_uses_the_model():
    got = live.live_skips(_skip_orders(), {}, rules=live.ALL_LIVE_RULES)
    assert got == [live.SKIP_MODEL_AGAINST, "", "", "", "unexplained gap"]


def test_opponent_shots_allowed_reads_the_latest_run_before_now(monkeypatch, tmp_path):
    from datetime import datetime, timezone
    feats, names = tmp_path / "feats", tmp_path / "names"
    for stamp, sa in (("20261208T134533605621Z", 25.0), ("20261208T193033741814Z", 31.0)):
        d = feats / "season=2026" / "slate_date=2026-12-08" / f"run_id=nhldaily_{stamp}_abc"
        d.mkdir(parents=True)
        pd.DataFrame({"player_id": [1], "opp_d10_sf_allowed_per_game": [sa]}).to_csv(d / "sog_features.csv", index=False)
    names.mkdir()
    pd.DataFrame({"player_id": [1], "full_name": ["Aaa Bbb"]}).to_csv(names / "names_2026-12-08.csv", index=False)
    monkeypatch.setattr(live, "SOG_FEATURES", feats)
    monkeypatch.setattr(live, "NAMES", names)
    early = live.opponent_shots_allowed("2026-12-08", datetime(2026, 12, 8, 15, tzinfo=timezone.utc))
    late = live.opponent_shots_allowed("2026-12-08", datetime(2026, 12, 8, 20, tzinfo=timezone.utc))
    assert 25.0 in early.values() and 31.0 in late.values()


def test_live_skips_books_lean_over():
    from backend.nhl import novig_paper_maker as paper
    o = pd.DataFrame({"description": ["Aaa Bbb 2.5 SHOTS_ON_GOAL", "Ccc Ddd 2.5 SHOTS_ON_GOAL", "Eee Fff 2.5 SHOTS_ON_GOAL"],
                      "maker_price": [0.55, 0.55, 0.55], "model_edge": [0.02, 0.02, 0.02], "skip_reason": ["", "", ""]})
    bp = {}
    for name, p in [("Aaa Bbb", 0.550), ("Ccc Ddd", 0.556)]:   # Novig's P(Under) = .56
        full, short = paper._model_keys(name)
        bp[full], bp["~" + short] = p, p
    assert live.live_skips(o, {}, bp, rules=live.ALL_LIVE_RULES) == [live.SKIP_BOOKS_LEAN_OVER, "", ""]


def test_live_skips_high_volume_shooter_any_opponent():
    from backend.nhl import novig_paper_maker as paper
    o = pd.DataFrame({"description": ["Aaa Bbb 2.5 SHOTS_ON_GOAL", "Ccc Ddd 2.5 SHOTS_ON_GOAL", "Eee Fff 2.5 SHOTS_ON_GOAL"],
                      "maker_price": [0.60, 0.60, 0.60], "model_edge": [0.02, 0.02, 0.02], "skip_reason": ["", "", ""]})
    v2 = {}
    for name, lam in [("Aaa Bbb", 2.3), ("Ccc Ddd", 2.29)]:
        full, short = paper._model_keys(name)
        v2[full], v2["~" + short] = lam, lam
    assert live.live_skips(o, {}, {}, v2, rules=live.ALL_LIVE_RULES) == [live.SKIP_HIGH_VOLUME, "", ""]


def test_v2_expected_sog_reads_the_latest_run_before_now(monkeypatch, tmp_path):
    from datetime import datetime, timezone
    feats, runs, names = tmp_path / "f", tmp_path / "r", tmp_path / "n"
    for stamp, lam in (("20261208T134905", 2.0), ("20261208T193409", 2.6)):
        rid = f"nhldaily_{stamp}123456Z_abc"
        (feats / "season=2026" / "slate_date=2026-12-08" / f"run_id={rid}").mkdir(parents=True)
        (runs / rid).mkdir(parents=True)
        pd.DataFrame({"player_id": [1], "hgb_expected_sog": [lam]}).to_csv(runs / rid / "sog_hgb_features.csv", index=False)
    names.mkdir()
    pd.DataFrame({"player_id": [1], "full_name": ["Aaa Bbb"]}).to_csv(names / "names_2026-12-08.csv", index=False)
    monkeypatch.setattr(live, "SOG_FEATURES", feats)
    monkeypatch.setattr(live, "DAILY_RUNS", runs)
    monkeypatch.setattr(live, "NAMES", names)
    early = live.v2_expected_sog("2026-12-08", datetime(2026, 12, 8, 15, tzinfo=timezone.utc))
    late = live.v2_expected_sog("2026-12-08", datetime(2026, 12, 8, 20, tzinfo=timezone.utc))
    assert set(early.values()) == {2.0} and set(late.values()) == {2.6}


def test_books_under_p_reads_the_last_snapshot_before_now(monkeypatch, tmp_path):
    import json
    from datetime import datetime, timezone
    def snap(stamp, over, under):
        d = tmp_path / "season=2026" / "slate_date=2026-12-08" / f"observation={stamp}.1Z_x"
        d.mkdir(parents=True)
        rows = [{"market": "player_shots_on_goal", "point": 2.5, "bookmaker": b, "description": "Aaa Bbb", "outcome": side,
                 "price": pr} for b in ("pinnacle", "novig") for side, pr in (("Over", over), ("Under", under))]
        (d / "normalized_odds.jsonl").write_text("\n".join(json.dumps(r) for r in rows))
    snap("20261208T134905", 100, -120)
    snap("20261208T193409", -120, 100)
    monkeypatch.setattr(live, "ODDS", tmp_path)
    early = live.books_under_p("2026-12-08", datetime(2026, 12, 8, 15, tzinfo=timezone.utc))
    late = live.books_under_p("2026-12-08", datetime(2026, 12, 8, 20, tzinfo=timezone.utc))
    assert max(early.values()) > 0.5 > max(late.values())


def test_books_under_p_drops_placeholder_pairs(monkeypatch, tmp_path):
    """Connor 2026-12-12: ProphetX Over -290 / Under -630 is no price; an earlier real pair still counts, alone it gives nothing."""
    import json
    from datetime import datetime, timezone
    def snap(stamp, rows):
        d = tmp_path / "season=2026" / "slate_date=2026-12-12" / f"observation={stamp}.1Z_x"
        d.mkdir(parents=True)
        (d / "normalized_odds.jsonl").write_text("\n".join(json.dumps(
            {"market": "player_shots_on_goal", "point": 2.5, "bookmaker": b, "description": n, "outcome": o, "price": p})
            for n, b, over, under in rows for o, p in (("Over", over), ("Under", under))))
    snap("20261212T134925", [("Kyle Connor", "prophetx", -290, -630), ("Aaa Bbb", "pinnacle", 100, -120)])
    snap("20261212T163422", [("Aaa Bbb", "prophetx", -290, -630)])
    monkeypatch.setattr(live, "ODDS", tmp_path)
    p = live.books_under_p("2026-12-12", datetime(2026, 12, 12, 18, tzinfo=timezone.utc))
    assert live._lookup(p, "Kyle Connor 2.5 SHOTS_ON_GOAL") is None
    assert round(live._lookup(p, "Aaa Bbb 2.5 SHOTS_ON_GOAL"), 3) == 0.522


def test_skipped_orders_are_logged_and_graded_by_rule(monkeypatch, tmp_path):
    from datetime import datetime, timezone
    monkeypatch.setattr(live, "OUT", tmp_path)
    orders = pd.DataFrame({"market_type": "SHOTS_ON_GOAL", "strike": 2.5, "side": "Under", "margin": 0.01,
                           "event_id": "e", "starts_ts": 1, "market_id": ["m1", "m2", "m3"], "outcome_id": ["o1", "o2", "o3"],
                           "description": ["A B 2.5 SHOTS_ON_GOAL", "C D 2.5 SHOTS_ON_GOAL", "E F 2.5 SHOTS_ON_GOAL"],
                           "maker_price": [0.5, 0.6, 0.55], "model_p": None, "model_edge": None, "opp_sa": None,
                           "books_p_under": None, "skip_reason": [live.SKIP_MODEL_AGAINST, live.SKIP_BOOKS_LEAN_OVER, ""]})
    live.log_skipped(orders, "2026-12-09", "live", datetime(2026, 12, 9, 18, tzinfo=timezone.utc))
    sk = pd.read_csv(tmp_path / "season=2026" / "slate_date=2026-12-09" / "skipped.csv")
    assert list(sk.outcome_id) == ["o1", "o2"] and list(sk.columns) == live.SKIPPED_FIELDS
    sk["status"] = ["LOSS", "WIN"]
    graded = pd.DataFrame({"slate_date": ["2026-12-09"], "maker_price": [0.55], "status": ["WIN"], "filled_contracts": [1000],
                           "profit_usd": [4.5]})
    r = live.rule_rows(graded, sk).set_index("group")
    assert r.loc["sent", "fill_profit_usd"] == 4.5
    assert r.loc[f"skipped: {live.SKIP_MODEL_AGAINST}", "all_filled_profit_usd"] == -5.0   # a loss at .50 = -$5 had it filled
    assert r.loc[f"skipped: {live.SKIP_BOOKS_LEAN_OVER}", "all_filled_profit_usd"] == 4.0  # a win at .60 = +$4


def _mem(pairs):
    from backend.nhl import novig_paper_maker as paper
    out = {}
    for name, lam in pairs:
        full, short = paper._model_keys(name)
        out[full], out["~" + short] = lam, lam
    return out


def test_live_skips_mem_role_replaces_the_upload_model_against_the_under():
    o = pd.DataFrame({"description": ["Aaa Bbb 2.5 SHOTS_ON_GOAL", "Ccc Ddd 2.5 SHOTS_ON_GOAL", "Eee Fff 2.5 SHOTS_ON_GOAL"],
                      "maker_price": [0.60, 0.60, 0.60], "model_edge": [-0.02, 0.05, -0.02], "skip_reason": ["", "", ""]})
    # Aaa: upload against, MEM_ROLE for (P(<=2 | 1.8) = .731) -> sent; Ccc: upload for, MEM_ROLE against (P(<=2 | 2.4) = .570)
    # -> MEM_ROLE skip; Eee: no MEM_ROLE figure -> the upload model decides
    got = live.live_skips(o, {}, {}, {}, _mem([("Aaa Bbb", 1.8), ("Ccc Ddd", 2.4)]), rules=live.ALL_LIVE_RULES)
    assert got == ["", live.SKIP_MEM_ROLE_AGAINST, live.SKIP_MODEL_AGAINST]


def test_mem_role_expected_sog_reads_the_latest_shadow_run_before_now(monkeypatch, tmp_path):
    from datetime import datetime, timezone
    shadows, names = tmp_path / "s", tmp_path / "n"
    for stamp, lam in (("20261208T134905123456Z", 2.0), ("20261208T193409123456Z", 2.6)):
        d = shadows / "season=2026" / "slate_date=2026-12-08" / f"run_id=nhldaily_{stamp}_abc" / "arm=SOG_MEM_ROLE"
        d.mkdir(parents=True)
        pd.DataFrame({"game_id": [1], "player_id": [7], "expected_sog": [lam]}).to_csv(d / "predictions.csv", index=False)
    names.mkdir()
    pd.DataFrame({"player_id": [7], "full_name": ["Aaa Bbb"]}).to_csv(names / "names_2026-12-08.csv", index=False)
    monkeypatch.setattr(live, "SOG_SHADOWS", shadows)
    monkeypatch.setattr(live, "NAMES", names)
    assert 2.0 in live.mem_role_expected_sog("2026-12-08", datetime(2026, 12, 8, 15, tzinfo=timezone.utc)).values()
    assert 2.6 in live.mem_role_expected_sog("2026-12-08", datetime(2026, 12, 8, 20, tzinfo=timezone.utc)).values()
    assert live.mem_role_expected_sog("2026-12-08", datetime(2026, 12, 8, 12, tzinfo=timezone.utc)) == {}


def test_ask_review_yes_no_and_drop():
    pick = pd.DataFrame({"description": ["A 2.5 SHOTS_ON_GOAL", "B 2.5 SHOTS_ON_GOAL", "C 2.5 SHOTS_ON_GOAL"]})
    go, declined = live.ask_review(pick, "yes")
    assert len(go) == 3 and not len(declined)
    go, declined = live.ask_review(pick, "drop 2, 3")
    assert list(go.description) == ["A 2.5 SHOTS_ON_GOAL"] and len(declined) == 2
    go, declined = live.ask_review(pick, "no")
    assert not len(go) and len(declined) == 3


def test_approve_day_review_drop_logs_declined_and_late_answer_reprices(monkeypatch, tmp_path):
    """Per-game review at send: the first answer comes 15 min late (re-priced, asked again), the second drops order 2."""
    clock = {"ms": 0}
    events = [dict(eventId="g1", startsTs=6 * H, description="A @ B")]
    priced, sent_bodies = [], []

    def orders_for(slate, evs, now, only_events=None):
        priced.append(now)
        return pd.DataFrame([dict(event_id="g1", market_id=f"m{i}", outcome_id=f"o{i}", market_type="SHOTS_ON_GOAL", strike=2.5,
                                  side="Under", margin=0.01, maker_price=0.6, starts_ts=6 * H, description=f"P{i} 2.5 SHOTS_ON_GOAL",
                                  skip_reason="", watch_run="", fair_over=0.39, american=-150) for i in (1, 2)])

    answers = iter(["yes", "yes", "drop 2"])   # morning approval, late answer, answer on the re-priced list

    def fake_input(prompt=""):
        a = next(answers)
        if a == "yes" and "Send these" in prompt:
            clock["ms"] += 15 * 60_000          # answered 15 minutes after pricing
        return a

    def fake_send(host, key, body):
        sent_bodies.append(body)
        return 201, f"id{len(sent_bodies)}", ""

    monkeypatch.setattr(live, "OUT", tmp_path)
    monkeypatch.setattr(live, "slate_events", lambda d: events)
    monkeypatch.setattr(live, "current_orders", orders_for)
    monkeypatch.setattr(live, "send", fake_send)
    monkeypatch.setattr(live, "pasted_key", lambda: ("kid", object()))
    monkeypatch.setattr(live, "check_key", lambda host, key: None)
    monkeypatch.setattr(live.subprocess, "Popen", lambda *a, **k: type("P", (), {"terminate": lambda self: None})())
    monkeypatch.setattr(live.time, "time", lambda: clock["ms"] / 1000)
    monkeypatch.setattr(live.time, "sleep", lambda s: clock.__setitem__("ms", clock["ms"] + int(s * 1000)))
    monkeypatch.setattr("builtins.input", fake_input)
    assert live.approve_day("2026-12-04", "paper", "host") == 0
    assert len(priced) == 2                                   # re-priced once after the late answer
    assert [b["outcomeId"] for b in sent_bodies] == ["o1"]
    skipped = pd.read_csv(live.ledger_path("2026-12-04").with_name("skipped.csv"), keep_default_na=False)
    assert list(skipped.skip_reason) == [live.SKIP_DECLINED] and list(skipped.description) == ["P2 2.5 SHOTS_ON_GOAL"]


def test_live_skips_default_is_books_lean_over_only():
    o = pd.DataFrame({"description": ["Aaa Bbb 2.5 SHOTS_ON_GOAL", "Ccc Ddd 2.5 SHOTS_ON_GOAL", "Eee Fff 2.5 SHOTS_ON_GOAL"],
                      "maker_price": [0.40, 0.55, 0.60], "model_edge": [-0.05, 0.02, 0.02], "skip_reason": ["", "", "unexplained gap"]})
    # Aaa: model against, high volume, high shooter vs weak D -> all switched off, sent; Ccc: books lean Over -> skipped;
    # Eee: the paper flag still applies
    got = live.live_skips(o, _mem([("Aaa Bbb", 30.0), ("Zzz Yyy", 20.0)]), _mem([("Ccc Ddd", 0.55)]), _mem([("Aaa Bbb", 3.0)]),
                          _mem([("Aaa Bbb", 3.0)]))
    assert got == ["", live.SKIP_BOOKS_LEAN_OVER, "unexplained gap"]


def test_review_list_groups_by_game_and_numbers_follow_the_list(capsys):
    o = pd.DataFrame([dict(event_id=e, market_id=f"m{i}", outcome_id=f"o{i}", market_type="SHOTS_ON_GOAL", strike=2.5, side="Under",
                           margin=0.01, maker_price=0.6, starts_ts=t, description=f"{n} 2.5 SHOTS_ON_GOAL", team=tm, skip_reason=r,
                           model_edge=0.01, mem_role_edge=0.01)
                      for i, (e, t, n, tm, r) in enumerate([("g2", 2 * H, "Zed Two", "BBB", ""), ("g1", 1 * H, "Amy One", "AAA", ""),
                                                             ("g1", 1 * H, "Cal One", "CCC", "books lean Over"),
                                                             ("g2", 2 * H, "Dan Two", "DDD", "")])])
    pick = live.select(o, pd.DataFrame(columns=["order_id", "market_id"]), per_game=6.0)   # $6 per game: g2 keeps one of two
    pick = live.review_order(pick, o)
    assert list(pick.description.str.split().str[0]) == ["Amy", "Zed"]   # g1 first (earlier start), then g2
    live.show_review(o, pick, None)
    out = capsys.readouterr().out
    assert out.index("AAA vs CCC") < out.index("BBB vs DDD")
    assert "over the game cap 1" in out and "skipped 1" in out
    go, _ = live.ask_review(pick, "drop 2")
    assert list(go.description) == ["Amy One 2.5 SHOTS_ON_GOAL"]


def test_approve_day_drop_offers_the_next_cap_cut_order(monkeypatch, tmp_path):
    """Five $6 Unders in one game: the $25 cap sends four; dropping one offers the fifth, then a drop on the refill ends it."""
    clock = {"ms": 0}
    events = [dict(eventId="g1", startsTs=6 * H, description="A @ B")]
    sent_bodies, prompts = [], []

    def orders_for(slate, evs, now, only_events=None):
        return pd.DataFrame([dict(event_id="g1", market_id=f"m{i}", outcome_id=f"o{i}", market_type="SHOTS_ON_GOAL", strike=2.5,
                                  side="Under", margin=0.01, maker_price=0.6, starts_ts=6 * H, description=f"P{i} 2.5 SHOTS_ON_GOAL",
                                  skip_reason="", watch_run="", fair_over=0.39, american=-150) for i in range(1, 6)])

    answers = iter(["yes", "drop 2", "yes"])

    def fake_input(prompt=""):
        prompts.append(prompt)
        return next(answers)

    def fake_send(host, key, body):
        sent_bodies.append(body)
        return 201, f"id{len(sent_bodies)}", ""

    monkeypatch.setattr(live, "OUT", tmp_path)
    monkeypatch.setattr(live, "slate_events", lambda d: events)
    monkeypatch.setattr(live, "current_orders", orders_for)
    monkeypatch.setattr(live, "send", fake_send)
    monkeypatch.setattr(live, "pasted_key", lambda: ("kid", object()))
    monkeypatch.setattr(live, "check_key", lambda host, key: None)
    monkeypatch.setattr(live.subprocess, "Popen", lambda *a, **k: type("P", (), {"terminate": lambda self: None})())
    monkeypatch.setattr(live.time, "time", lambda: clock["ms"] / 1000)
    monkeypatch.setattr(live.time, "sleep", lambda s: clock.__setitem__("ms", clock["ms"] + int(s * 1000)))
    monkeypatch.setattr("builtins.input", fake_input)
    assert live.approve_day("2026-12-04", "paper", "host") == 0
    assert "refill" in prompts[-1]
    assert sorted(b["outcomeId"] for b in sent_bodies) == ["o1", "o3", "o4", "o5"]
    skipped = pd.read_csv(live.ledger_path("2026-12-04").with_name("skipped.csv"), keep_default_na=False)
    assert list(skipped.description) == ["P2 2.5 SHOTS_ON_GOAL"]


def test_refill_stops_when_the_refill_is_dropped_and_skips_a_stale_answer(monkeypatch):
    o = pd.DataFrame([dict(event_id="g1", market_id=f"m{i}", market_type="SHOTS_ON_GOAL", strike=2.5, side="Under", margin=0.01,
                           maker_price=0.6, starts_ts=1, description=f"P{i} 2.5 SHOTS_ON_GOAL", skip_reason="") for i in range(1, 7)])
    sent = pd.DataFrame(columns=live.LEDGER_FIELDS)
    pick = live.select(o, sent, per_game=25.0)
    go, declined = live.ask_review(pick, "drop 1")
    now = live.datetime.fromtimestamp(0, live.timezone.utc)
    monkeypatch.setattr(live, "show_review", lambda *a, **k: None)
    monkeypatch.setattr(live.time, "time", lambda: 0)
    monkeypatch.setattr("builtins.input", lambda p="": "drop 1")
    g2, d2 = live.refill_drops(o, go, declined, sent, [{}], now)
    assert list(g2.market_id) == ["m2", "m3", "m4"] and list(d2.market_id) == ["m1", "m5"]
    monkeypatch.setattr(live.time, "time", lambda: live.REVIEW_STALE_SECONDS + 1)
    monkeypatch.setattr("builtins.input", lambda p="": "yes")
    g3, d3 = live.refill_drops(o, go, declined, sent, [{}], now)
    assert list(g3.market_id) == ["m2", "m3", "m4"] and list(d3.market_id) == ["m1"]
