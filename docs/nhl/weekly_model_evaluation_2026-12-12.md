# NHL weekly model evaluation — week ending 2026-12-12

Schedule: automatic weekly build is on; next report due 2026-12-20 (week ending 2026-12-19).

Week: 2026-12-06 to 2026-12-12 (7 slates with production rows). W-L table season to date: SOG (production and shadows) from 2026-10-08, Points HGB as production from 2026-10-10, Moneyline, Puck Line and Saves from 2026-10-01. Every other table covers the current production model only: SOG HGB from 2026-11-15, Points (current model identity) from 2026-12-10; retired models appear only in the gap table, labelled. Governed grades only. Two-sided lines from 2026-10-10: only picks whose exact line had the same book or prediction market quoting both Over and Under before the prediction (`backend/nhl/two_sided_lines.py`).

## Where every model stands (W-L)

| Lane | Model | Week | Win % | Season | Win % |
|---|---|---:|---:|---:|---:|
| moneyline | NHL_MONEYLINE_SHOT_FINISHING_CHALLENGER_V3 | 33-18 | 64.7% | 301-201 | 60.0% |
| moneyline | NHL_MONEYLINE_TEAM_SCHEDULE_LOGIT_CONTROL_V2 | 32-19 | 62.7% | 296-206 | 59.0% |
| points | production: HGB | 4704-789 | 85.6% | 41768-7012 | 85.6% |
| points | shadow: Phoenix (same players) | 2445-3048 | 44.5% | 21222-26373 | 44.6% |
| puck_line | NHL_PUCK_LINE_SHOT_PRIOR_CHALLENGER_V2 | 4-2 | 66.7% | 190-267 | 41.6% |
| puck_line | NHL_STANDARD_PUCK_LINE_SIMPLE_BASELINE_V1 | 4-2 | 66.7% | 193-264 | 42.2% |
| saves | production | 884-442 | 66.7% | 8976-4050 | 68.9% |
| sog | production | 4312-1175 | 78.6% | 39734-10756 | 78.7% |
| sog | shadow: A_PRIOR_SEASON_CARRY_FORWARD | 0-0 | — | 21540-6003 | 78.2% |
| sog | shadow: B_PRIOR_SEASON_RECENCY_WEIGHTED | 0-0 | — | 21376-6167 | 77.6% |
| sog | shadow: C_MULTISEASON_SHRUNK_PLAYER | 0-0 | — | 21605-5938 | 78.4% |
| sog | shadow: D_PLAYER_ROLE_HIERARCHICAL | 0-0 | — | 23055-6429 | 78.2% |
| sog | shadow: F_CURRENT_PRESEASON_UPDATE | 0-0 | — | 21917-6649 | 76.7% |
| sog | shadow: G_COLD_START_TO_CURRENT_SEASON_BLEND | 0-0 | — | 23142-6342 | 78.5% |
| sog | shadow: Poisson formula (latest pregame) | 0-0 | — | 12589-3503 | 78.2% |
| sog | shadow: SHRUNK_180 (latest pregame) | 0-0 | — | 12769-3323 | 79.3% |

## Probability quality (production SOG and Points HGB)

Brier and log loss on P(over); lower is better. Mean pick probability vs actual win rate shows calibration.

| Lane | Window | n | W-L | Win % | Mean pick prob | Brier | Log loss |
|---|---|---:|---:|---:|---:|---:|---:|
| sog | week | 5487 | 4312-1175 | 78.6% | 80.0% | 0.1470 | 0.4497 |
| sog | season | 21633 | 17060-4573 | 78.9% | 80.0% | 0.1459 | 0.4473 |
| points | week | 3018 | 2599-419 | 86.1% | 86.1% | 0.0992 | 0.3174 |
| points | season | 3018 | 2599-419 | 86.1% | 86.1% | 0.0992 | 0.3174 |

## Two-sided lines (production SOG and Points HGB)

The same measures on picks whose line had a two-sided quote: the level where the model meets the market. Share = two-sided picks out of all settled picks on slates with quote evidence.

| Lane | Window | n | Share | W-L | Win % | Mean pick prob | Brier | Log loss |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sog | week | 2056 | 37.5% | 1394-662 | 67.8% | 69.4% | 0.2045 | 0.5934 |
| sog | season | 7488 | 34.6% | 4954-2534 | 66.2% | 67.6% | 0.2125 | 0.6134 |
| points | week | 1393 | 46.2% | 1068-325 | 76.7% | 76.2% | 0.1558 | 0.4714 |
| points | season | 1393 | 46.2% | 1068-325 | 76.7% | 76.2% | 0.1558 | 0.4714 |

## By line and side (week / season)

| Lane | Line | Side | Week W-L | Week two-sided | Season W-L | Season win % | Season two-sided | Two-sided win % |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| points | 0.5 | OVER | 108-74 | 105-74 | 108-74 | 59.3% | 105-74 | 58.7% |
| points | 0.5 | UNDER | 595-229 | 334-165 | 595-229 | 72.2% | 334-165 | 66.9% |
| points | 1.5 | UNDER | 912-94 | 456-73 | 912-94 | 90.7% | 456-73 | 86.2% |
| points | 2.5 | UNDER | 984-22 | 173-13 | 984-22 | 97.8% | 173-13 | 93.0% |
| sog | 1.5 | OVER | 403-222 | 330-187 | 1561-909 | 63.2% | 1203-736 | 62.0% |
| sog | 1.5 | UNDER | 813-391 | 177-144 | 3247-1494 | 68.5% | 733-576 | 56.0% |
| sog | 2.5 | OVER | 58-40 | 53-32 | 211-194 | 52.1% | 174-160 | 52.1% |
| sog | 2.5 | UNDER | 1383-348 | 375-189 | 5505-1301 | 80.9% | 1499-699 | 68.2% |
| sog | 3.5 | OVER | 1-4 | 1-4 | 8-13 | 38.1% | 8-12 | 40.0% |
| sog | 3.5 | UNDER | 1654-170 | 458-106 | 6528-662 | 90.8% | 1337-351 | 79.2% |

## Model vs market by gap (two-sided lines, season to date)

Gap = model probability on its side minus the market's no-vig probability on that side (median across books). Lower log loss is better; the closer of the two shows who forecast better. `sog formula` is the Poisson formula: production until 2026-10-25, the `sog_poisson_formula_shadow` lane after (latest pregame capture per player-game). `points retired models` is production Points before the current model; for history only.

| Lane | Gap | Side | Week W-L | Season W-L | Win % | Model | Market | Log loss model | Log loss market |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| points | model 10+ below | OVER | 3-0 | 3-0 | 100.0% | 51.1% | 62.9% | 0.6722 | 0.4651 |
| points | model 10+ below | UNDER | 2-0 | 2-0 | 100.0% | 60.5% | 74.2% | 0.5029 | 0.2982 |
| points | within 10 | OVER | 101-74 | 101-74 | 57.7% | 59.7% | 59.2% | 0.6608 | 0.6605 |
| points | within 10 | UNDER | 937-244 | 937-244 | 79.3% | 78.6% | 75.6% | 0.4421 | 0.4530 |
| points | 10-15 above | OVER | 1-0 | 1-0 | 100.0% | 76.8% | 66.0% | 0.2646 | 0.4155 |
| points | 10-15 above | UNDER | 19-7 | 19-7 | 73.1% | 78.6% | 67.0% | 0.5566 | 0.5627 |
| points | over 15 above | UNDER | 5-0 | 5-0 | 100.0% | 79.3% | 63.0% | 0.2319 | 0.4634 |
| points retired models | model 10+ below | OVER | 0-0 | 34-8 | 81.0% | 55.1% | 68.9% | 0.6278 | 0.5216 |
| points retired models | model 10+ below | UNDER | 1-0 | 57-21 | 73.1% | 58.3% | 70.8% | 0.6443 | 0.6044 |
| points retired models | within 10 | OVER | 103-57 | 1355-863 | 61.1% | 58.7% | 58.6% | 0.6607 | 0.6552 |
| points retired models | within 10 | UNDER | 709-209 | 11521-3182 | 78.4% | 79.6% | 76.5% | 0.4681 | 0.4650 |
| points retired models | 10-15 above | OVER | 0-1 | 29-23 | 55.8% | 61.7% | 50.0% | 0.6523 | 0.6515 |
| points retired models | 10-15 above | UNDER | 24-20 | 798-409 | 66.1% | 78.5% | 66.5% | 0.6354 | 0.5852 |
| points retired models | over 15 above | OVER | 0-0 | 8-13 | 38.1% | 56.6% | 37.6% | 0.6794 | 0.5812 |
| points retired models | over 15 above | UNDER | 2-2 | 355-270 | 56.8% | 76.6% | 56.6% | 0.7698 | 0.6460 |
| sog | model 10+ below | OVER | 1-0 | 5-2 | 71.4% | 54.1% | 65.1% | 0.6498 | 0.5882 |
| sog | model 10+ below | UNDER | 0-4 | 5-7 | 41.7% | 56.8% | 68.0% | 0.6953 | 0.7865 |
| sog | within 10 | OVER | 372-214 | 1310-873 | 60.0% | 62.0% | 59.7% | 0.6578 | 0.6533 |
| sog | within 10 | UNDER | 942-393 | 3324-1477 | 69.2% | 69.9% | 67.6% | 0.5892 | 0.5854 |
| sog | 10-15 above | OVER | 11-9 | 65-30 | 68.4% | 68.8% | 57.1% | 0.6070 | 0.6377 |
| sog | 10-15 above | UNDER | 59-32 | 194-122 | 61.4% | 71.9% | 60.1% | 0.6651 | 0.6422 |
| sog | over 15 above | OVER | 0-0 | 5-3 | 62.5% | 71.9% | 52.0% | 0.5384 | 0.6062 |
| sog | over 15 above | UNDER | 9-10 | 46-20 | 69.7% | 73.6% | 55.9% | 0.6506 | 0.6676 |
| sog formula | model 10+ below | OVER | 0-0 | 38-13 | 74.5% | 55.2% | 68.5% | 0.6546 | 0.5802 |
| sog formula | model 10+ below | UNDER | 0-0 | 208-58 | 78.2% | 60.6% | 74.9% | 0.5925 | 0.5292 |
| sog formula | within 10 | OVER | 0-0 | 919-645 | 58.8% | 61.4% | 58.6% | 0.6537 | 0.6491 |
| sog formula | within 10 | UNDER | 0-0 | 2268-938 | 70.7% | 69.7% | 67.9% | 0.5728 | 0.5653 |
| sog formula | 10-15 above | OVER | 0-0 | 319-267 | 54.4% | 66.6% | 54.2% | 0.6688 | 0.6381 |
| sog formula | 10-15 above | UNDER | 0-0 | 483-275 | 63.7% | 75.3% | 63.0% | 0.6683 | 0.6219 |
| sog formula | over 15 above | OVER | 0-0 | 283-264 | 51.7% | 71.0% | 50.4% | 0.7491 | 0.6655 |
| sog formula | over 15 above | UNDER | 0-0 | 490-288 | 63.0% | 78.0% | 56.8% | 0.7008 | 0.6382 |

## Your searches vs the market (current models, season to date)

The operator's 8rain searches as saved in the station (EV or Edge, Fair Odds range) applied to the current models' predictions on both sides of two-sided lines, at the best price quoted before the prediction at BetOnline, Novig, Kalshi or Pinnacle, after Novig's taker fee (the station's filters include fees). Market = the median no-vig probability on that side across books, as in the gap table. A search finds real edge only if its win rate beats the market, not just the model; the price has to beat the market too for a profit. Price beats market = share of plays whose price was better than market fair (NHL Backlog P2.55).

| Search | Plays | Per slate | Week W-L | Season W-L | Win % | Model | Market | Price | ROI | Price beats market |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Points Over 0.5 | 130 | 43.3 | 60-70 | 60-70 | 46.2% | 52.3% | 49.4% | 50.0% | -8.0% | 28.5% |
| Points Under 0.5 | 33 | 11.0 | 23-10 | 23-10 | 69.7% | 52.3% | 48.9% | 50.4% | +38.2% | 6.1% |
| Points Over 1.5 | 9 | 3.0 | 3-6 | 3-6 | 33.3% | 31.3% | 26.4% | 26.7% | +18.5% | 22.2% |
| SOG Over 1.5 | 101 | 3.9 | 10-17 | 57-44 | 56.4% | 64.9% | 55.9% | 57.2% | -1.2% | 30.7% |
| SOG Under 1.5 | 164 | 6.3 | 20-24 | 91-73 | 55.5% | 57.8% | 47.7% | 49.9% | +9.2% | 17.7% |

## Your searches this week (all books, then your four books)

The same searches on this week's plays only. All books = the best price quoted before the prediction at any book; your four books = BetOnline, Novig, Kalshi or Pinnacle. Plays differ between the two because the search's edge is measured against each scope's best price. These are the models' qualifying plays, not the wagers you placed (those are in the station dailies).

| Books | Search | Plays | W-L | Win % | Model | Market | Price | ROI | Price beats market |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| All books | Points Over 0.5 | 159 | 68-91 | 42.8% | 49.1% | 46.1% | 46.8% | -8.8% | 30.8% |
| All books | Points Under 0.5 | 34 | 23-11 | 67.6% | 52.3% | 49.1% | 50.5% | +34.2% | 8.8% |
| All books | Points Over 1.5 | 15 | 3-12 | 20.0% | 25.1% | 21.7% | 21.2% | -28.9% | 60.0% |
| All books | SOG Over 1.5 | 32 | 11-21 | 34.4% | 65.3% | 56.5% | 57.9% | -39.8% | 28.1% |
| All books | SOG Under 1.5 | 105 | 46-59 | 43.8% | 60.6% | 50.0% | 51.9% | -17.5% | 21.0% |
| Your four books | Points Over 0.5 | 130 | 60-70 | 46.2% | 52.3% | 49.4% | 50.0% | -8.0% | 28.5% |
| Your four books | Points Under 0.5 | 33 | 23-10 | 69.7% | 52.3% | 48.9% | 50.4% | +38.2% | 6.1% |
| Your four books | Points Over 1.5 | 9 | 3-6 | 33.3% | 31.3% | 26.4% | 26.7% | +18.5% | 22.2% |
| Your four books | SOG Over 1.5 | 27 | 10-17 | 37.0% | 65.6% | 56.6% | 58.2% | -34.9% | 29.6% |
| Your four books | SOG Under 1.5 | 44 | 20-24 | 45.5% | 53.5% | 44.8% | 46.2% | -7.5% | 20.5% |

## Week from zero: every prediction by EV band

Every priced prediction of the current models this week, both sides (the model's pick and the other side), no search settings, at the best price quoted before the prediction: all books, then your four books. EV = model probability x decimal price - 1, in 10-point bands. Cell = ROI per unit staked (plays). Below it, the current practice in the same bands: your searches' plays (four books) and your placed SOG and Points wagers (station dailies, EV from the station's No-Vig at the price taken).

| Source | Lane | Line | Side | <-40 | -40..-30 | -30..-20 | -20..-10 | -10..0 | 0..10 | 10..20 | 20..30 | 30..40 | 40..50 | 50..60 | 60+ | All |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| All books | points | 0.5 | OVER | -75% (11) | -56% (18) | -35% (67) | -4% (128) | -2% (257) | -21% (160) | +35% (29) | +29% (5) | -100% (2) | -100% (1) |  |  | -11.2% (678) |
| All books | points | 0.5 | UNDER |  | -100% (1) | -38% (4) | -9% (58) | -1% (294) | +10% (242) | +11% (69) | -41% (8) | -100% (1) | -100% (1) |  |  | +2.5% (678) |
| All books | points | 1.5 | OVER | -89% (102) | -67% (83) | -3% (123) | -21% (99) | -16% (88) | +45% (49) | -27% (11) | -33% (10) |  |  |  |  | -29.9% (565) |
| All books | points | 1.5 | UNDER |  |  |  | -11% (6) | -5% (261) | +6% (252) | -19% (10) |  |  |  |  |  | -0.3% (529) |
| All books | points | 2.5 | OVER | -63% (251) | -57% (66) | +47% (46) | -85% (43) | +51% (24) | -100% (6) | -100% (3) | -100% (3) |  |  | -100% (1) |  | -47.7% (443) |
| All books | points | 2.5 | UNDER |  |  |  |  | -0% (116) | -2% (70) |  |  |  |  |  |  | -0.9% (186) |
| All books | sog | 1.5 | OVER | +11% (16) | -7% (23) | -3% (55) | -1% (136) | -1% (321) | +7% (263) | -24% (68) | +94% (4) |  |  |  |  | -0.0% (886) |
| All books | sog | 1.5 | UNDER | -62% (15) | -54% (41) | -10% (74) | -5% (147) | -12% (299) | +3% (175) | -7% (101) | -26% (20) | -51% (5) | -100% (2) | -100% (1) |  | -10.8% (880) |
| All books | sog | 2.5 | OVER | -25% (50) | -28% (49) | -37% (83) | -16% (151) | +8% (208) | +24% (140) | -5% (60) | -16% (22) | +22% (5) |  |  |  | -4.7% (768) |
| All books | sog | 2.5 | UNDER |  | +16% (4) | -30% (17) | -5% (104) | -6% (289) | -7% (223) | -0% (47) | +21% (9) | +91% (1) |  |  |  | -5.9% (694) |
| All books | sog | 3.5 | OVER | -45% (143) | -4% (86) | -42% (133) | +18% (146) | +5% (118) | -24% (70) | +31% (37) | -23% (21) | -100% (2) | -100% (6) |  |  | -14.2% (762) |
| All books | sog | 3.5 | UNDER |  |  | +5% (3) | -17% (103) | -5% (415) | +0% (117) | -2% (21) | -8% (2) |  |  |  |  | -5.7% (661) |
| Your four books | points | 0.5 | OVER | -38% (6) | +1% (2) | -52% (28) | -4% (75) | -9% (211) | -13% (136) | +12% (23) | +208% (1) |  |  |  |  | -10.7% (482) |
| Your four books | points | 0.5 | UNDER |  | -32% (3) | -100% (3) | -1% (36) | +3% (200) | +9% (174) | +11% (44) | -68% (5) | -100% (1) | -100% (1) |  |  | +3.6% (467) |
| Your four books | points | 1.5 | OVER | -54% (80) | -47% (67) | -35% (104) | -26% (83) | +13% (82) | +19% (32) | -33% (12) | +237% (2) |  |  |  |  | -24.8% (462) |
| Your four books | points | 1.5 | UNDER |  |  |  | -26% (4) | -7% (195) | +6% (228) | -19% (10) |  |  |  |  |  | -0.9% (437) |
| Your four books | points | 2.5 | OVER | -80% (281) | -27% (39) | +22% (34) | -70% (34) | +113% (15) | -100% (3) | -100% (2) | -100% (3) |  |  | -100% (1) |  | -59.4% (412) |
| Your four books | points | 2.5 | UNDER |  |  |  |  | -0% (110) | -3% (68) |  |  |  |  |  |  | -1.3% (178) |
| Your four books | sog | 1.5 | OVER |  | -22% (5) | -21% (23) | +1% (90) | -0% (296) | +7% (228) | -19% (58) | +80% (1) |  |  |  |  | -0.0% (701) |
| Your four books | sog | 1.5 | UNDER | -67% (32) | -52% (46) | -3% (69) | -12% (138) | -13% (227) | +4% (122) | -8% (48) | -28% (8) | -100% (1) | -100% (1) |  |  | -13.9% (692) |
| Your four books | sog | 2.5 | OVER | -56% (28) | -32% (43) | -23% (73) | -11% (161) | +11% (202) | +15% (118) | -5% (51) | -29% (15) | +204% (2) |  |  |  | -3.9% (693) |
| Your four books | sog | 2.5 | UNDER |  | +16% (4) | -23% (20) | -6% (111) | -9% (289) | -6% (218) | -8% (36) | +28% (7) |  |  |  |  | -7.2% (685) |
| Your four books | sog | 3.5 | OVER | -55% (135) | -12% (103) | -10% (139) | -3% (142) | +2% (92) | -22% (47) | -2% (18) | -40% (13) | -100% (2) | -100% (1) |  |  | -17.5% (692) |
| Your four books | sog | 3.5 | UNDER |  |  | +4% (4) | -17% (102) | -5% (385) | -3% (116) | +5% (13) | -8% (2) |  |  |  |  | -6.1% (622) |

Current practice in the same bands:

| Source | Lane | Line | Side | <-40 | -40..-30 | -30..-20 | -20..-10 | -10..0 | 0..10 | 10..20 | 20..30 | 30..40 | 40..50 | 50..60 | 60+ | All |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Searches (four books) | points | 0.5 | OVER |  |  |  |  |  | -13% (106) | +12% (23) | +208% (1) |  |  |  |  | -6.6% (130) |
| Searches (four books) | points | 0.5 | UNDER |  |  |  |  |  | +35% (28) | +71% (5) |  |  |  |  |  | +40.3% (33) |
| Searches (four books) | points | 1.5 | OVER |  |  |  |  |  |  | -40% (7) | +237% (2) |  |  |  |  | +21.1% (9) |
| Searches (four books) | sog | 1.5 | OVER |  |  |  |  |  |  | -34% (27) |  |  |  |  |  | -34.0% (27) |
| Searches (four books) | sog | 1.5 | UNDER |  |  |  |  |  |  | +5% (34) | -28% (8) | -100% (1) | -100% (1) |  |  | -6.0% (44) |
| Placed wagers | points | 0.5 | OVER |  |  |  |  |  | -2% (60) | -34% (13) | -100% (1) |  |  |  |  | -8.7% (74) |
| Placed wagers | points | 0.5 | UNDER |  |  |  |  |  | -2% (14) | -100% (1) |  |  |  |  |  | -8.6% (15) |
| Placed wagers | points | 1.5 | OVER |  |  |  |  |  |  | -100% (1) |  |  |  |  |  | -100.0% (1) |
| Placed wagers | sog | 0.5 | UNDER | +212% (1) |  |  |  |  |  |  |  |  |  |  |  | +212.5% (1) |
| Placed wagers | sog | 1.5 | OVER |  |  |  |  |  | +6% (2) | -53% (23) |  |  |  |  |  | -48.1% (25) |
| Placed wagers | sog | 1.5 | UNDER |  |  |  |  |  |  | -2% (30) | -100% (4) | +135% (1) |  |  |  | -9.1% (35) |

## Areas for improvement (season, segments with at least 40 picks)

Gap = actual win rate minus the model's average confidence in its pick. Negative means overconfident.

| Lane | Line | Side | Band | n | Win % | Predicted | Gap |
|---|---:|---|---|---:|---:|---:|---:|
| sog | 2.5 | OVER | .60-.70 | 144 | 57.6% | 64.3% | -6.6 pts |
| sog | 2.5 | OVER | .50-.55 | 140 | 46.4% | 52.4% | -6.0 pts |
| sog | 2.5 | OVER | .55-.60 | 98 | 52.0% | 57.6% | -5.6 pts |
| sog | 1.5 | OVER | .70-1.00 | 658 | 74.0% | 77.4% | -3.4 pts |
| sog | 1.5 | OVER | .55-.60 | 462 | 55.6% | 57.4% | -1.8 pts |
| sog | 2.5 | UNDER | .30-.40 | 903 | 63.3% | 65.1% | -1.8 pts |
| points | 0.5 | UNDER | .40-.45 | 86 | 62.8% | 57.8% | +5.0 pts |
| sog | 3.5 | UNDER | .30-.40 | 212 | 70.8% | 65.4% | +5.4 pts |
| sog | 2.5 | UNDER | .40-.45 | 321 | 63.6% | 57.6% | +6.0 pts |

Two-sided lines only (at least 40 picks):

| Lane | Line | Side | Band | n | Win % | Predicted | Gap |
|---|---:|---|---|---:|---:|---:|---:|
| sog | 1.5 | UNDER | .00-.30 | 90 | 63.3% | 73.4% | -10.0 pts |
| sog | 2.5 | OVER | .60-.70 | 111 | 56.8% | 64.1% | -7.4 pts |
| sog | 1.5 | UNDER | .30-.40 | 462 | 56.9% | 64.3% | -7.3 pts |
| sog | 2.5 | OVER | .50-.55 | 123 | 48.0% | 52.5% | -4.5 pts |
| sog | 2.5 | OVER | .55-.60 | 87 | 54.0% | 57.5% | -3.5 pts |
| points | 0.5 | OVER | .55-.60 | 46 | 54.3% | 57.6% | -3.3 pts |
| sog | 3.5 | UNDER | .30-.40 | 179 | 68.7% | 65.2% | +3.5 pts |
| points | 0.5 | UNDER | .40-.45 | 84 | 61.9% | 57.8% | +4.1 pts |
| sog | 2.5 | UNDER | .40-.45 | 281 | 63.0% | 57.6% | +5.4 pts |

## Improvement log

New this week: none. Still flagged: IMP-048, IMP-047, IMP-056, IMP-061, IMP-057, IMP-041, IMP-058, IMP-053, IMP-054, IMP-055. Open or in test: 23. Full log: `docs/nhl/model_improvement_log.md`.

## Data health

Latest player performance pulse: `NHL PULSE 2026-12-12: FAIL | 4 lanes verified | new transitions 47321 | invalid evidence 0 | invalid identities 20 | hash mismatches 0 | missing files 0`

## Not yet covered

- Closing-line value.
- Moneyline and Puck Line probability quality (W-L only above).
