# NHL EV bands by week — week ending 2026-12-12

Current week = 12-06 to 12-12; last week = 11-29 to 12-05; past 4 weeks = 11-15 to 12-12 (review weeks run Sunday to Saturday, reviewed Sunday).

Every priced prediction of the current production models on market lines (2+ books price both sides before the prediction), both sides, no search settings, at the best price quoted before the prediction. EV = model probability x decimal price - 1, 10-point bands, negative bands included; Over and Under under each band; All = best price at all books, Four = best price at your four books. Cell = ROI % per unit staked (plays); – = no plays. Above each table: the books that gave a best price used in it. Thin lines (fewer than 2 books, mostly alternate lines) are kept in `ev_band_weeks.csv`. Points start with the current model (2026-11-17); Saves with theirs (2026-11-02), all goalie lines pooled. Rebuilt by the weekly evaluation; the monthly view (`ev_band_month.md`) every fourth Sunday.

## Findings to review

Decision: KEEP, TRY, WATCH or REJECT; PENDING until you decide. Change it in `backend/nhl/config/nhl_weekly_review_register_v1.json`. Cell = ROI % (plays), market lines. Baseline: week ending 2026-12-05; decisions start at the 2026-12-13 review.

| Id | Decision | Finding | Books | last week | current week | past 4 weeks | Source | Note |
|---|---|---|---|---:|---:|---:|---|---|
| F7 | PENDING | SOG 3.5 Over at EV -10 to +10 wins | All | -5.9 (34) | -2.7 (34) | +7.9 (169) | EV band grid 2026-12-05 | Proposed TRY. Long prices; on paper only. 12-13 proposal WATCH, not TRY: past 4 weeks all +7.9% (169) but four -2.0% (160). |
| F7 | PENDING | SOG 3.5 Over at EV -10 to +10 wins | Four | -1.4 (31) | +17.6 (33) | -2.0 (160) | EV band grid 2026-12-05 | Proposed TRY. Long prices; on paper only. 12-13 proposal WATCH, not TRY: past 4 weeks all +7.9% (169) but four -2.0% (160). |
| F9 | TRY (2026-12-06) | Points 0.5 Over at EV 0 to +30 wins (MRL; station search, Fair Odds blank) | Four | – | -7.7 (160) | -7.7 (160) | MRL backtest 11-16..12-05 (tmp/roi/points_mrl_band_table.md); station search adopted by operator 2026-12-06 | Backtest four books +5.8% (627); every fair band positive at EV 0-10, so no Fair Odds range. 12-13 proposal: keep TRY, minimum EV 5. MATCHUP_SEASON 11-16..12-12 after a 1.5% fee: EV 5+ four +9.9% (271), all +14.4% (396); EV 0-5 about -1.6% (484) four, -4.6% (608) all. |
| F9 | TRY (2026-12-06) | Points 0.5 Over at EV 0 to +30 wins (MRL; station search, Fair Odds blank) | All | – | -11.8 (173) | -11.8 (173) | MRL backtest 11-16..12-05 (tmp/roi/points_mrl_band_table.md); station search adopted by operator 2026-12-06 | Backtest four books +5.8% (627); every fair band positive at EV 0-10, so no Fair Odds range. 12-13 proposal: keep TRY, minimum EV 5. MATCHUP_SEASON 11-16..12-12 after a 1.5% fee: EV 5+ four +9.9% (271), all +14.4% (396); EV 0-5 about -1.6% (484) four, -4.6% (608) all. |
| F5 | PENDING | Points 0.5 Over at EV +10 to +20 wins | All | – | +25.3 (26) | +25.3 (26) | EV band grid 2026-12-05 | Proposed WATCH. Stronger at all books than at the four. Found on 2f0824cf; Points production is MRL from 2026-12-06, so read it on MRL weeks. 12-13 proposal WATCH: four +12.3% (23), all +25.3% (26). |
| F5 | PENDING | Points 0.5 Over at EV +10 to +20 wins | Four | – | +12.3 (23) | +12.3 (23) | EV band grid 2026-12-05 | Proposed WATCH. Stronger at all books than at the four. Found on 2f0824cf; Points production is MRL from 2026-12-06, so read it on MRL weeks. 12-13 proposal WATCH: four +12.3% (23), all +25.3% (26). |
| F10 | TRY (2026-12-06) | Points 1.5 Over at EV +10 to +30 wins (MRL; station search, Fair Odds blank) | Four | – | +5.4 (14) | +5.4 (14) | MRL backtest 11-16..12-05 (tmp/roi/points_mrl_band_table.md); station search adopted by operator 2026-12-06 | Backtest four books +21.5% (72) at 10-20, +56.9% (25) at 20-30; EV 0-10 lost -6.4% (163). 12-13 proposal: keep TRY. MATCHUP_SEASON 11-16..12-12 after fee: four +6.7% (98, SE 24.0), all -5.7% (135). |
| F10 | TRY (2026-12-06) | Points 1.5 Over at EV +10 to +30 wins (MRL; station search, Fair Odds blank) | All | – | -18.1 (18) | -18.1 (18) | MRL backtest 11-16..12-05 (tmp/roi/points_mrl_band_table.md); station search adopted by operator 2026-12-06 | Backtest four books +21.5% (72) at 10-20, +56.9% (25) at 20-30; EV 0-10 lost -6.4% (163). 12-13 proposal: keep TRY. MATCHUP_SEASON 11-16..12-12 after fee: four +6.7% (98, SE 24.0), all -5.7% (135). |
| F3 | PENDING | SOG 1.5 Over at EV +20 to +30 loses (skip) | Four | +50.6 (4) | +80.0 (1) | +10.6 (22) | EV band grid 2026-12-05 | Proposed TRY. Skip rule on paper; few plays (40 season at the four). 12-13 proposal REJECT the skip: the band won, past 4 weeks four +10.6% (22), all +27.5% (27). |
| F3 | PENDING | SOG 1.5 Over at EV +20 to +30 loses (skip) | All | +61.3 (5) | +94.3 (4) | +27.5 (27) | EV band grid 2026-12-05 | Proposed TRY. Skip rule on paper; few plays (40 season at the four). 12-13 proposal REJECT the skip: the band won, past 4 weeks four +10.6% (22), all +27.5% (27). |
| F8 | PENDING | SOG 2.5 Over at EV +20 to +30 wins | All | +3.5 (8) | +7.8 (10) | +19.2 (38) | EV band grid 2026-12-05 | Proposed WATCH. All books only; few plays. 12-13 proposal WATCH: past 4 weeks four +16.7% (29), all +19.2% (38). |
| F8 | PENDING | SOG 2.5 Over at EV +20 to +30 wins | Four | -10.7 (6) | +6.7 (10) | +16.7 (29) | EV band grid 2026-12-05 | Proposed WATCH. All books only; few plays. 12-13 proposal WATCH: past 4 weeks four +16.7% (29), all +19.2% (38). |
| F2 | PENDING | SOG 1.5 at EV -10 to 0 wins (both sides) | Four | -8.0 (336) | -8.0 (347) | -5.2 (1414) | 12-01 review (P2.73) | Proposed REJECT. Held only at the 1 pm all-books price; at the price before the prediction it is flat at all books and loses at the four. 12-13 proposal REJECT: past 4 weeks four -5.2% (1,414), all -1.7% (1,428). |
| F2 | PENDING | SOG 1.5 at EV -10 to 0 wins (both sides) | All | -0.8 (320) | -7.0 (372) | -1.7 (1428) | 12-01 review (P2.73) | Proposed REJECT. Held only at the 1 pm all-books price; at the price before the prediction it is flat at all books and loses at the four. 12-13 proposal REJECT: past 4 weeks four -5.2% (1,414), all -1.7% (1,428). |
| F6 | PENDING | SOG 2.5 Under at EV 0 to +10 wins | Four | +19.7 (94) | -10.6 (125) | +1.7 (393) | weekly grid 2026-12-05 (+5.1%) | Proposed WATCH. Small edge at both scopes; the next band (+10 to +20) loses at the four. 12-13 proposal WATCH: past 4 weeks about +1.7% at both scopes; this week -10.6% / -11.9%. |
| F6 | PENDING | SOG 2.5 Under at EV 0 to +10 wins | All | +15.7 (118) | -11.9 (130) | +1.6 (490) | weekly grid 2026-12-05 (+5.1%) | Proposed WATCH. Small edge at both scopes; the next band (+10 to +20) loses at the four. 12-13 proposal WATCH: past 4 weeks about +1.7% at both scopes; this week -10.6% / -11.9%. |
| F1 | PENDING | SOG 1.5 Under at EV +10 to +30 wins | Four | +16.6 (46) | -7.0 (48) | +8.1 (183) | EV band grid 2026-12-05 | Proposed KEEP. Holds in the month and the season at both scopes. 12-13 proposal KEEP: past 4 weeks four +8.1% (183), all +5.7% (320); this week lost. |
| F1 | PENDING | SOG 1.5 Under at EV +10 to +30 wins | All | +17.5 (75) | -4.7 (89) | +5.7 (320) | EV band grid 2026-12-05 | Proposed KEEP. Holds in the month and the season at both scopes. 12-13 proposal KEEP: past 4 weeks four +8.1% (183), all +5.7% (320); this week lost. |
| F4 | PENDING | Points 0.5 Under at EV +20 and up loses | Four | – | -77.3 (7) | -77.3 (7) | EV band grid 2026-12-05 | Proposed WATCH. Model expects too few points (P2.99, P2.103); fix on the model side, not a skip rule. Found on 2f0824cf; Points production is MRL from 2026-12-06, so read it on MRL weeks. 12-13 proposal WATCH: 7 to 9 plays, three slates of the current model. |
| F4 | PENDING | Points 0.5 Under at EV +20 and up loses | All | – | -65.0 (9) | -65.0 (9) | EV band grid 2026-12-05 | Proposed WATCH. Model expects too few points (P2.99, P2.103); fix on the model side, not a skip rule. Found on 2f0824cf; Points production is MRL from 2026-12-06, so read it on MRL weeks. 12-13 proposal WATCH: 7 to 9 plays, three slates of the current model. |

## Tests, shadows and backlog items to review

| Backlog | Item | Kind | Status | Check |
|---|---|---|---|---|
| P2.74, P2.89, P2.92 | SOG candidate shadows SOG_MEM_ROLE, SOG_MR_LINEUP, SOG_MR_LINEUP_OUT | shadow | running | daily log loss x1000 vs V2; weekly |
| P2.116, P2.52 | SOG shadows MATCHUP_SOG (bend b - 0.43, about 0.38) and MATCHUP_SOG_E50 (fixed 0.5, from 2026-12-11, scored back to 11-16) | shadow | running | weekly: the plays where E50 and MATCHUP_SOG disagree (model side EV 0%+, all books and four), ROI each; backtest start 10-26..12-10: only-0.5 +4.9% (301), only-0.38 -6.2% (278); raise MATCHUP's bend if the lean holds |
| P2.58, P2.96, P2.106 | Points production MATCHUP_SEASON on MRL (from 2026-12-10; MRL production 2026-12-06..12-10) vs shadows MRL, 2f0824cf, B23, LONG | shadow | running | weekly: MATCHUP_SEASON vs MRL and 2f0824cf paired log loss and ROI by line-side; derived fallback count; stingy-defense overshoot; top-defense 0.5 and 2.5 early-season tiers |
| P2.122 | Points shadows TGS_COMBINED (read at 0.5) and TGS_COMBINED_A025 (read at 1.5) vs production MATCHUP_SEASON (from 2026-12-11, scored back to 11-16) | shadow | running | weekly: Points 0.5 first (ROI by side, all books and four, EV bands; two-sided log loss vs market), then 1.5; backtest 11-16..12-10 pregame: 0.5 TGS_COMBINED +3.6% / +4.1% vs MATCHUP_SEASON +1.9% / +2.1%; 1.5 A025 +3.9% / +0.6% vs +1.7% / +0.4%; 2.5 stays MATCHUP_SEASON |
| P2.98 | Skip plays the market moved 1+ point against (SOG from 12-01, Points from 12-02) | forward test | counting | weekly, tmp/roi/toward.py |
| P2.90 | SOG market moved 3+ points toward our side | forward test | counting | weekly, tmp/roi/toward.py |
| P2.76 | Short-NHL-stint SOG 2.5 paper rules | paper test | counting | decide at 250 counted Under plays |
| P2.118 | Points 6.5 game-total Unders | station test | counting | daily line; weekly |
| P2.43 | Plus-money picks | collection | collecting | weekly |
| P2.49 | Hot-streak tag | watch | watch | weekly |
| P2.95 | SOG players whose disagreements with the market keep losing | lead | lean, no decision | decide try or reject |
| P2.116 | Novig live maker, one line | live trial | running | weekly fills and P/L |
| P2.47, P2.64, P2.65 | Trials: NHL.com lineups, Daily Faceoff lines, Novig order books | trial | running to 2026-12-31 | keep or stop at 12-31 |
| P2.58 | Station search Points 0.5 Under: Fair Odds -122 to -100 (model 50-55%), EV 0 to 10 (MRL; adopted 2026-12-06 at -133, narrowed to -122 the same day) | setting | TRY | weekly: Under 0.5 ROI for model fair 50-55% at EV 0-10 (backtest about +14.3%, 148; the dropped 55-57% band was +2.7%, 65); the EV grid alone cannot show the fair band |
| P2.77 | Station search SOG 1.5 Under: EV 10 and up, Fair Odds blank (already saved in the station; recorded 2026-12-07, operator: stay with it for now). Replaces the recorded fair -300..-133, Edge 10+. EV is after fees, as the station shows it: pass when the play's after-fee EV is below 10 (operator 2026-12-07) | setting | TRY | weekly: SOG 1.5 Under ROI at EV 10+ with no fair range (backtest 10-25..12-05, four books +15.7%, 268, 6.7/slate; all books +11.0%, 486); against the old Edge 10+ fair -300..-133 (four +25.3%, 41); F1 (EV 10..30) covers most of it; backtests are before fees: with a ~1.5% Novig upfront fee, after-fee EV 10+ was four +16.0% (216, 5.4/slate), and the plays the fee drops (pre-fee 10+, after <10) were four +5.7% (52), all -3.3% (72) |
| P2.77 | Station search SOG 1.5 Over: Fair Odds -500 to -133, Edge 6 to 10 (station screenshot 2026-12-07; operator keeps it over EV 10-20 and EV 0-20, same day). The cap at 10 was not in the earlier record (Edge 6+) | setting | TRY | weekly: SOG 1.5 Over ROI for fair -500..-133 at Edge 6-10 (backtest 10-25..12-05, four books +14.2%, 163, 4.1/slate; all books +7.6%, 201); the cut-off Edge 10+ was -15.6% (38) four, -8.4% (51) all; F3 (EV +20..+30 skip) overlaps the cap |
| P2.65 | Novig maker half-point rebalancing vs static (replay, forward from 2026-12-08, pre-registered 2026-12-07) | forward test | counting | weekly report only: half point minus static, total and SE (tmp/roi/half_point_forward.py); decide after 20+ forward slates: candidate only if above 0 and at least 2 SE |

## Every EV band

### points 0.5

All books: Bally Bet, BetMGM, BetOnline, BetOpenly, BetRivers, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Hard Rock, Kalshi, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Kalshi, Novig, Pinnacle.

| Side | EV | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| Over | below −40 | – | -100.0 (2) | -100.0 (2) | – | -25.2 (5) | -25.2 (5) |
| Over | −40 to −30 | – | – | – | – | +1.0 (2) | +1.0 (2) |
| Over | −30 to −20 | – | -40.9 (27) | -40.9 (27) | – | -51.8 (28) | -51.8 (28) |
| Over | −20 to −10 | – | -9.6 (77) | -9.6 (77) | – | -4.5 (75) | -4.5 (75) |
| Over | −10 to 0 | – | -5.6 (221) | -5.6 (221) | – | -9.0 (211) | -9.0 (211) |
| Over | 0 to +10 | – | -18.8 (144) | -18.8 (144) | – | -12.7 (136) | -12.7 (136) |
| Over | +10 to +20 | – | +25.3 (26) | +25.3 (26) | – | +12.3 (23) | +12.3 (23) |
| Over | +20 to +30 | – | +2.7 (3) | +2.7 (3) | – | +208.0 (1) | +208.0 (1) |
| Over | +30 to +40 | – | -100.0 (1) | -100.0 (1) | – | – | – |
| Under | −40 to −30 | – | -100.0 (1) | -100.0 (1) | – | -32.0 (3) | -32.0 (3) |
| Under | −30 to −20 | – | -100.0 (2) | -100.0 (2) | – | -100.0 (3) | -100.0 (3) |
| Under | −20 to −10 | – | -15.1 (36) | -15.1 (36) | – | -1.3 (36) | -1.3 (36) |
| Under | −10 to 0 | – | +8.7 (189) | +8.7 (189) | – | +3.4 (200) | +3.4 (200) |
| Under | 0 to +10 | – | +9.5 (200) | +9.5 (200) | – | +8.5 (174) | +8.5 (174) |
| Under | +10 to +20 | – | +10.3 (64) | +10.3 (64) | – | +11.0 (44) | +11.0 (44) |
| Under | +20 to +30 | – | -55.0 (7) | -55.0 (7) | – | -68.2 (5) | -68.2 (5) |
| Under | +30 to +40 | – | -100.0 (1) | -100.0 (1) | – | -100.0 (1) | -100.0 (1) |
| Under | +40 to +50 | – | -100.0 (1) | -100.0 (1) | – | -100.0 (1) | -100.0 (1) |

### points 1.5

All books: Bally Bet, BetMGM, BetOnline, BetRivers, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Hard Rock, Kalshi, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Kalshi, Novig, Pinnacle.

| Side | EV | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| Over | below −40 | – | -73.6 (43) | -73.6 (43) | – | -41.7 (63) | -41.7 (63) |
| Over | −40 to −30 | – | -52.6 (57) | -52.6 (57) | – | -44.6 (64) | -44.6 (64) |
| Over | −30 to −20 | – | -15.9 (102) | -15.9 (102) | – | -33.9 (103) | -33.9 (103) |
| Over | −20 to −10 | – | -13.1 (90) | -13.1 (90) | – | -25.0 (82) | -25.0 (82) |
| Over | −10 to 0 | – | -11.8 (84) | -11.8 (84) | – | +12.2 (80) | +12.2 (80) |
| Over | 0 to +10 | – | +52.5 (44) | +52.5 (44) | – | +18.8 (32) | +18.8 (32) |
| Over | +10 to +20 | – | -27.1 (11) | -27.1 (11) | – | -33.2 (12) | -33.2 (12) |
| Over | +20 to +30 | – | -3.9 (7) | -3.9 (7) | – | +236.5 (2) | +236.5 (2) |
| Under | −20 to −10 | – | -26.1 (4) | -26.1 (4) | – | -26.1 (4) | -26.1 (4) |
| Under | −10 to 0 | – | -7.3 (189) | -7.3 (189) | – | -7.5 (189) | -7.5 (189) |
| Under | 0 to +10 | – | +5.6 (235) | +5.6 (235) | – | +5.7 (225) | +5.7 (225) |
| Under | +10 to +20 | – | -19.4 (10) | -19.4 (10) | – | -19.4 (10) | -19.4 (10) |

### points 2.5

All books: Bally Bet, BetOnline, BetRivers, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Kalshi, Novig, ProphetX.  
Four books: BetOnline, Kalshi, Novig.

| Side | EV | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| Over | below −40 | – | -100.0 (23) | -100.0 (23) | – | -100.0 (27) | -100.0 (27) |
| Over | −40 to −30 | – | -24.4 (21) | -24.4 (21) | – | -20.6 (20) | -20.6 (20) |
| Over | −30 to −20 | – | +72.6 (24) | +72.6 (24) | – | +65.7 (25) | +65.7 (25) |
| Over | −20 to −10 | – | -80.5 (32) | -80.5 (32) | – | -65.8 (30) | -65.8 (30) |
| Over | −10 to 0 | – | +158.8 (14) | +158.8 (14) | – | +146.0 (13) | +146.0 (13) |
| Over | 0 to +10 | – | -100.0 (4) | -100.0 (4) | – | -100.0 (3) | -100.0 (3) |
| Over | +10 to +20 | – | -100.0 (2) | -100.0 (2) | – | -100.0 (2) | -100.0 (2) |
| Over | +20 to +30 | – | -100.0 (3) | -100.0 (3) | – | -100.0 (3) | -100.0 (3) |
| Over | +50 to +60 | – | -100.0 (1) | -100.0 (1) | – | -100.0 (1) | -100.0 (1) |
| Under | −10 to 0 | – | -0.6 (68) | -0.6 (68) | – | -0.8 (68) | -0.8 (68) |
| Under | 0 to +10 | – | -2.3 (56) | -2.3 (56) | – | -2.8 (54) | -2.8 (54) |

### saves (all lines)

All books: BetMGM, BetOnline, BetOpenly, Bovada, Caesars, Courtside, DraftKings, ESPN BET, FanDuel, Fliff, Hard Rock, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Novig, Pinnacle.

| Side | EV | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| Over | below −40 | – | – | – | – | -100.0 (2) | -100.0 (3) |
| Over | −40 to −30 | +87.0 (1) | -100.0 (2) | +16.4 (9) | – | -53.4 (3) | +30.8 (9) |
| Over | −30 to −20 | -20.6 (18) | +25.1 (19) | -8.3 (65) | -31.9 (18) | +48.1 (16) | -7.6 (65) |
| Over | −20 to −10 | -36.0 (23) | -10.2 (43) | -7.3 (168) | -34.3 (25) | -6.1 (43) | -8.0 (157) |
| Over | −10 to 0 | +28.7 (32) | +17.9 (31) | +12.0 (123) | +22.1 (32) | +6.3 (32) | +6.0 (105) |
| Over | 0 to +10 | -83.3 (11) | +40.0 (10) | -21.7 (36) | -77.5 (8) | +56.9 (9) | -23.0 (26) |
| Over | +10 to +20 | – | -23.3 (5) | -45.2 (7) | – | -100.0 (1) | -100.0 (2) |
| Over | +20 to +30 | – | – | +210.0 (1) | – | – | – |
| Under | below −40 | – | – | – | – | – | +3.1 (1) |
| Under | −40 to −30 | – | – | – | – | +1.6 (2) | -23.4 (4) |
| Under | −30 to −20 | – | – | – | +47.2 (1) | – | +27.3 (3) |
| Under | −20 to −10 | +108.0 (1) | -19.2 (5) | +13.1 (7) | +108.0 (1) | -27.6 (8) | -5.6 (15) |
| Under | −10 to 0 | +44.9 (15) | -36.9 (13) | +8.9 (61) | +29.6 (19) | -51.1 (13) | +0.2 (68) |
| Under | 0 to +10 | -20.8 (34) | -14.5 (45) | -7.0 (164) | -22.1 (32) | -3.8 (45) | -6.6 (145) |
| Under | +10 to +20 | +33.3 (27) | +11.3 (38) | +0.2 (139) | +30.6 (26) | -24.0 (28) | +1.4 (104) |
| Under | +20 to +30 | -1.2 (8) | -33.9 (9) | +0.5 (37) | +52.6 (4) | -33.3 (6) | -19.4 (20) |
| Under | +40 to +50 | – | – | +186.0 (1) | – | – | – |

### sog 1.5

All books: Bally Bet, BetMGM, BetOnline, BetOpenly, BetRivers, Bovada, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Fliff, Hard Rock, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Novig, Pinnacle.

| Side | EV | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| Over | below −40 | -100.0 (1) | +63.0 (3) | +16.5 (6) | – | – | -100.0 (1) |
| Over | −40 to −30 | +42.6 (8) | -34.4 (6) | -29.8 (28) | +41.6 (5) | -2.5 (4) | -24.0 (20) |
| Over | −30 to −20 | -63.8 (23) | -5.0 (31) | -29.4 (93) | -57.9 (18) | -17.7 (22) | -35.0 (83) |
| Over | −20 to −10 | -1.3 (71) | -6.6 (81) | -4.5 (280) | +0.8 (64) | +0.5 (73) | -1.7 (277) |
| Over | −10 to 0 | -7.8 (149) | -5.7 (175) | +1.3 (677) | -8.7 (164) | -6.9 (167) | -2.1 (713) |
| Over | 0 to +10 | +2.0 (193) | +10.8 (195) | +4.0 (808) | +4.5 (176) | +9.6 (184) | +4.9 (742) |
| Over | +10 to +20 | +14.7 (55) | -27.9 (64) | -6.4 (270) | +10.2 (45) | -19.5 (57) | -5.7 (219) |
| Over | +20 to +30 | +61.3 (5) | +94.3 (4) | +27.5 (27) | +50.6 (4) | +80.0 (1) | +10.6 (22) |
| Over | +30 to +40 | – | – | -42.5 (4) | – | – | -23.3 (3) |
| Over | +60 and up | +290.0 (1) | – | +290.0 (1) | – | – | – |
| Under | below −40 | – | – | -100.0 (1) | -100.0 (4) | -66.6 (15) | -60.7 (63) |
| Under | −40 to −30 | -100.0 (1) | -100.0 (7) | -55.4 (20) | -73.3 (15) | -91.7 (12) | -44.6 (59) |
| Under | −30 to −20 | -55.4 (26) | +7.7 (30) | -6.7 (114) | -28.2 (37) | +22.5 (35) | -6.4 (147) |
| Under | −20 to −10 | -22.7 (97) | +3.0 (93) | -5.2 (421) | -1.4 (94) | -6.9 (100) | -1.7 (473) |
| Under | −10 to 0 | +5.4 (171) | -8.1 (197) | -4.4 (751) | -7.3 (172) | -9.1 (180) | -8.3 (701) |
| Under | 0 to +10 | +5.4 (130) | +10.9 (136) | +2.0 (547) | +10.4 (103) | +9.5 (108) | +0.2 (433) |
| Under | +10 to +20 | +11.1 (58) | +1.7 (78) | +4.4 (257) | +12.2 (39) | -0.4 (43) | +5.5 (152) |
| Under | +20 to +30 | +39.3 (17) | -49.9 (11) | +10.9 (63) | +41.4 (7) | -64.0 (5) | +21.1 (31) |
| Under | +30 to +40 | +41.4 (5) | -38.7 (4) | +15.8 (15) | +24.2 (4) | -100.0 (1) | +19.8 (6) |
| Under | +40 to +50 | +110.0 (1) | -100.0 (2) | -30.0 (3) | – | -100.0 (1) | -100.0 (1) |
| Under | +50 to +60 | – | -100.0 (1) | +10.0 (2) | – | – | – |

### sog 2.5

All books: Bally Bet, BetMGM, BetOnline, BetOpenly, BetRivers, Bovada, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Hard Rock, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Novig, Pinnacle.

| Side | EV | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| Over | below −40 | +120.0 (1) | -100.0 (1) | -21.4 (7) | +120.0 (1) | -100.0 (1) | -32.1 (8) |
| Over | −40 to −30 | -27.0 (7) | -100.0 (5) | -7.9 (21) | -43.2 (9) | -100.0 (6) | -23.9 (25) |
| Over | −30 to −20 | -34.5 (11) | -10.5 (24) | +6.9 (68) | -7.4 (10) | -7.5 (26) | +15.8 (84) |
| Over | −20 to −10 | -3.1 (40) | +4.3 (61) | -1.6 (227) | -21.4 (53) | +8.3 (69) | -7.8 (263) |
| Over | −10 to 0 | -8.0 (121) | +10.5 (118) | -2.8 (477) | -5.7 (117) | +7.7 (115) | -3.6 (484) |
| Over | 0 to +10 | -28.4 (88) | +9.1 (77) | -12.6 (376) | -23.6 (84) | +3.5 (76) | -14.4 (360) |
| Over | +10 to +20 | +36.1 (27) | -2.8 (34) | +1.6 (156) | +36.7 (23) | +0.1 (28) | +4.6 (120) |
| Over | +20 to +30 | +3.5 (8) | +7.8 (10) | +19.2 (38) | -10.7 (6) | +6.7 (10) | +16.7 (29) |
| Over | +30 to +40 | +117.0 (1) | +50.0 (2) | +36.2 (8) | +117.0 (1) | +199.0 (1) | +117.8 (5) |
| Under | below −40 | – | – | – | – | – | -82.8 (6) |
| Under | −40 to −30 | – | – | – | – | – | -37.4 (25) |
| Under | −30 to −20 | -55.0 (4) | -100.0 (1) | -59.0 (10) | -54.0 (7) | -7.7 (5) | -23.2 (50) |
| Under | −20 to −10 | +33.4 (23) | +2.7 (29) | +4.9 (148) | +18.9 (40) | +0.8 (39) | +1.1 (206) |
| Under | −10 to 0 | +3.4 (122) | -4.1 (122) | +3.9 (550) | +0.5 (134) | -8.9 (125) | +1.6 (555) |
| Under | 0 to +10 | +15.7 (118) | -11.9 (130) | +1.6 (490) | +19.7 (94) | -10.6 (125) | +1.7 (393) |
| Under | +10 to +20 | -11.4 (28) | -3.0 (41) | -3.3 (148) | -22.7 (24) | -10.8 (31) | -15.0 (112) |
| Under | +20 to +30 | +9.0 (8) | +11.3 (8) | +4.1 (29) | +22.8 (4) | +28.2 (7) | +17.3 (16) |
| Under | +30 to +40 | – | +90.9 (1) | -4.5 (2) | -100.0 (1) | – | -100.0 (2) |
| Under | +40 to +50 | -100.0 (1) | – | -100.0 (1) | – | – | – |

### sog 3.5

All books: Bally Bet, BetMGM, BetOnline, BetOpenly, BetRivers, Bovada, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Hard Rock, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Novig, Pinnacle.

| Side | EV | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| Over | below −40 | – | +19.0 (3) | -10.8 (4) | – | +19.0 (3) | -28.6 (5) |
| Over | −40 to −30 | -100.0 (1) | +41.0 (2) | +80.5 (11) | -100.0 (1) | -6.0 (3) | +16.2 (17) |
| Over | −30 to −20 | +13.1 (7) | -68.0 (15) | -33.1 (50) | -5.2 (8) | -50.1 (17) | -31.5 (66) |
| Over | −20 to −10 | -35.7 (11) | +41.7 (23) | -21.0 (96) | -20.4 (14) | +23.2 (23) | -3.4 (98) |
| Over | −10 to 0 | -19.6 (22) | +1.5 (20) | +1.7 (98) | -30.6 (22) | +37.7 (23) | +8.4 (95) |
| Over | 0 to +10 | +19.3 (12) | -8.8 (14) | +16.6 (71) | +70.1 (9) | -28.6 (10) | -17.1 (65) |
| Over | +10 to +20 | +190.5 (2) | +100.0 (5) | -8.6 (29) | +156.0 (1) | -37.5 (4) | +5.3 (19) |
| Over | +20 to +30 | – | -100.0 (2) | +23.1 (8) | – | -100.0 (2) | -100.0 (4) |
| Over | +30 to +40 | – | -100.0 (1) | -100.0 (2) | – | – | -100.0 (1) |
| Over | +40 to +50 | – | – | -100.0 (3) | – | – | -100.0 (2) |
| Over | +60 and up | – | – | -100.0 (1) | – | – | -100.0 (1) |
| Under | −40 to −30 | – | – | – | – | – | +3.1 (1) |
| Under | −30 to −20 | – | – | – | – | – | -7.2 (5) |
| Under | −20 to −10 | – | +7.0 (4) | +12.0 (19) | – | +3.3 (7) | -6.4 (57) |
| Under | −10 to 0 | -12.6 (18) | +5.3 (31) | -0.3 (162) | -14.3 (25) | +5.4 (37) | +2.1 (144) |
| Under | 0 to +10 | +7.5 (25) | +1.5 (29) | +2.8 (121) | +9.7 (21) | -10.7 (28) | -4.3 (105) |
| Under | +10 to +20 | -12.0 (12) | +1.2 (19) | +2.8 (65) | -17.3 (9) | +13.0 (11) | +1.8 (37) |
| Under | +20 to +30 | – | -8.3 (2) | +23.1 (5) | – | -8.3 (2) | -8.3 (2) |
| Under | +30 to +40 | – | – | +135.0 (1) | – | – | +135.0 (1) |

