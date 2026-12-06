# NHL weekly model evaluation — week ending 2026-12-05

Schedule: automatic weekly build is on; next report due 2026-12-13 (week ending 2026-12-12).

Week: 2026-11-29 to 2026-12-05 (7 slates with production rows). W-L table season to date: SOG (production and shadows) from 2026-10-08, Points HGB as production from 2026-10-10, Moneyline, Puck Line and Saves from 2026-10-01. Every other table covers the current production model only: SOG HGB from 2026-11-15, Points (current model identity) from 2026-11-16; retired models appear only in the gap table, labelled. Governed grades only. Two-sided lines from 2026-10-10: only picks whose exact line had the same book or prediction market quoting both Over and Under before the prediction (`backend/nhl/two_sided_lines.py`).

## Where every model stands (W-L)

| Lane | Model | Week | Win % | Season | Win % |
|---|---|---:|---:|---:|---:|
| moneyline | NHL_MONEYLINE_SHOT_FINISHING_CHALLENGER_V3 | 29-19 | 60.4% | 268-183 | 59.4% |
| moneyline | NHL_MONEYLINE_TEAM_SCHEDULE_LOGIT_CONTROL_V2 | 31-17 | 64.6% | 264-187 | 58.5% |
| points | production: HGB | 4446-729 | 85.9% | 37064-6223 | 85.6% |
| points | shadow: Phoenix (same players) | 2292-2883 | 44.3% | 18777-23325 | 44.6% |
| puck_line | NHL_PUCK_LINE_SHOT_PRIOR_CHALLENGER_V2 | 22-26 | 45.8% | 186-265 | 41.2% |
| puck_line | NHL_STANDARD_PUCK_LINE_SIMPLE_BASELINE_V1 | 22-26 | 45.8% | 189-262 | 41.9% |
| saves | production | 878-370 | 70.4% | 8092-3608 | 69.2% |
| sog | production | 4085-1090 | 78.9% | 35422-9581 | 78.7% |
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
| sog | week | 5175 | 4085-1090 | 78.9% | 80.1% | 0.1455 | 0.4470 |
| sog | season | 16146 | 12748-3398 | 79.0% | 79.9% | 0.1455 | 0.4465 |
| points | week | 5175 | 4446-729 | 85.9% | 86.5% | 0.0982 | 0.3114 |
| points | season | 15606 | 13361-2245 | 85.6% | 86.4% | 0.1005 | 0.3175 |

## Two-sided lines (production SOG and Points HGB)

The same measures on picks whose line had a two-sided quote: the level where the model meets the market. Share = two-sided picks out of all settled picks on slates with quote evidence.

| Lane | Window | n | Share | W-L | Win % | Mean pick prob | Brier | Log loss |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sog | week | 1754 | 33.9% | 1165-589 | 66.4% | 67.7% | 0.2103 | 0.6079 |
| sog | season | 5432 | 33.6% | 3560-1872 | 65.5% | 67.0% | 0.2156 | 0.6209 |
| points | week | 2355 | 45.5% | 1766-589 | 75.0% | 76.7% | 0.1651 | 0.5000 |
| points | season | 7047 | 45.2% | 5276-1771 | 74.9% | 76.4% | 0.1669 | 0.5037 |

## By line and side (week / season)

| Lane | Line | Side | Week W-L | Week two-sided | Season W-L | Season win % | Season two-sided | Two-sided win % |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| points | 0.5 | OVER | 177-125 | 174-122 | 541-375 | 59.1% | 534-366 | 59.3% |
| points | 0.5 | UNDER | 994-429 | 528-324 | 2978-1308 | 69.5% | 1598-955 | 62.6% |
| points | 1.5 | OVER | 2-0 | 2-0 | 3-1 | 75.0% | 3-1 | 75.0% |
| points | 1.5 | UNDER | 1580-143 | 766-124 | 4745-453 | 91.3% | 2266-381 | 85.6% |
| points | 2.5 | UNDER | 1693-32 | 296-19 | 5094-108 | 97.9% | 875-68 | 92.8% |
| sog | 1.5 | OVER | 362-222 | 245-158 | 1158-687 | 62.8% | 873-549 | 61.4% |
| sog | 1.5 | UNDER | 787-354 | 190-134 | 2434-1103 | 68.8% | 556-432 | 56.3% |
| sog | 2.5 | OVER | 41-50 | 29-40 | 153-154 | 49.8% | 121-128 | 48.6% |
| sog | 2.5 | UNDER | 1323-311 | 380-179 | 4122-953 | 81.2% | 1124-510 | 68.8% |
| sog | 3.5 | OVER | 2-0 | 2-0 | 7-9 | 43.8% | 7-8 | 46.7% |
| sog | 3.5 | UNDER | 1570-153 | 319-78 | 4874-492 | 90.8% | 879-245 | 78.2% |

## Model vs market by gap (two-sided lines, season to date)

Gap = model probability on its side minus the market's no-vig probability on that side (median across books). Lower log loss is better; the closer of the two shows who forecast better. `sog formula` is the Poisson formula: production until 2026-10-25, the `sog_poisson_formula_shadow` lane after (latest pregame capture per player-game). `points retired models` is production Points before the current model; for history only.

| Lane | Gap | Side | Week W-L | Season W-L | Win % | Model | Market | Log loss model | Log loss market |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| points | model 10+ below | OVER | 4-0 | 6-2 | 75.0% | 53.7% | 65.3% | 0.6702 | 0.6008 |
| points | model 10+ below | UNDER | 1-0 | 7-2 | 77.8% | 58.7% | 70.4% | 0.6380 | 0.5716 |
| points | within 10 | OVER | 171-120 | 527-360 | 59.4% | 58.4% | 58.6% | 0.6672 | 0.6655 |
| points | within 10 | UNDER | 1487-410 | 4496-1260 | 78.1% | 79.4% | 76.0% | 0.4671 | 0.4664 |
| points | 10-15 above | OVER | 1-2 | 2-5 | 28.6% | 61.3% | 49.6% | 0.7167 | 0.5940 |
| points | 10-15 above | UNDER | 90-42 | 203-113 | 64.2% | 75.6% | 63.9% | 0.6401 | 0.6078 |
| points | over 15 above | OVER | 0-0 | 2-0 | 100.0% | 59.5% | 40.7% | 0.5211 | 0.8994 |
| points | over 15 above | UNDER | 12-15 | 33-29 | 53.2% | 74.9% | 57.4% | 0.8000 | 0.6828 |
| points retired models | model 10+ below | OVER | 0-0 | 28-6 | 82.4% | 55.4% | 69.7% | 0.6178 | 0.5029 |
| points retired models | model 10+ below | UNDER | 0-0 | 49-19 | 72.1% | 58.4% | 71.0% | 0.6447 | 0.6103 |
| points retired models | within 10 | OVER | 0-0 | 725-446 | 61.9% | 58.8% | 58.6% | 0.6583 | 0.6502 |
| points retired models | within 10 | UNDER | 0-0 | 6316-1713 | 78.7% | 79.9% | 76.9% | 0.4685 | 0.4635 |
| points retired models | 10-15 above | OVER | 0-0 | 27-17 | 61.4% | 61.8% | 50.0% | 0.6356 | 0.6593 |
| points retired models | 10-15 above | UNDER | 0-0 | 571-276 | 67.4% | 79.8% | 67.7% | 0.6285 | 0.5733 |
| points retired models | over 15 above | OVER | 0-0 | 6-13 | 31.6% | 56.3% | 37.3% | 0.6961 | 0.5477 |
| points retired models | over 15 above | UNDER | 0-0 | 320-239 | 57.2% | 76.8% | 56.4% | 0.7643 | 0.6404 |
| sog | model 10+ below | OVER | 2-0 | 4-2 | 66.7% | 54.7% | 65.8% | 0.6437 | 0.6041 |
| sog | model 10+ below | UNDER | 1-2 | 5-3 | 62.5% | 58.3% | 69.6% | 0.6566 | 0.6537 |
| sog | within 10 | OVER | 253-191 | 938-659 | 58.7% | 61.9% | 59.4% | 0.6635 | 0.6589 |
| sog | within 10 | UNDER | 829-358 | 2382-1084 | 68.7% | 68.9% | 66.7% | 0.5986 | 0.5941 |
| sog | 10-15 above | OVER | 20-7 | 54-21 | 72.0% | 68.9% | 57.3% | 0.5965 | 0.6398 |
| sog | 10-15 above | UNDER | 43-26 | 135-90 | 60.0% | 72.0% | 60.1% | 0.6840 | 0.6508 |
| sog | over 15 above | OVER | 1-0 | 5-3 | 62.5% | 71.9% | 52.0% | 0.5384 | 0.6062 |
| sog | over 15 above | UNDER | 16-5 | 37-10 | 78.7% | 73.9% | 56.2% | 0.5613 | 0.6507 |
| sog formula | model 10+ below | OVER | 0-0 | 38-13 | 74.5% | 55.2% | 68.5% | 0.6546 | 0.5802 |
| sog formula | model 10+ below | UNDER | 0-0 | 208-58 | 78.2% | 60.6% | 74.9% | 0.5925 | 0.5292 |
| sog formula | within 10 | OVER | 0-0 | 919-645 | 58.8% | 61.4% | 58.6% | 0.6537 | 0.6491 |
| sog formula | within 10 | UNDER | 0-0 | 2268-938 | 70.7% | 69.7% | 67.9% | 0.5728 | 0.5653 |
| sog formula | 10-15 above | OVER | 0-0 | 319-267 | 54.4% | 66.6% | 54.2% | 0.6688 | 0.6381 |
| sog formula | 10-15 above | UNDER | 0-0 | 483-275 | 63.7% | 75.3% | 63.0% | 0.6683 | 0.6219 |
| sog formula | over 15 above | OVER | 0-0 | 283-264 | 51.7% | 71.0% | 50.4% | 0.7491 | 0.6655 |
| sog formula | over 15 above | UNDER | 0-0 | 490-288 | 63.0% | 78.0% | 56.8% | 0.7008 | 0.6382 |

## Your searches vs the market (current models, season to date)

The operator's 8rain searches applied to the current models' picks on two-sided lines, at the best price quoted before the prediction at BetOnline, Novig, Kalshi or Pinnacle. Market = the median no-vig probability on that side across books, as in the gap table. A search finds real edge only if its win rate beats the market, not just the model; the price has to beat the market too for a profit. Price beats market = share of plays whose price was better than market fair (NHL Backlog P2.55).

| Search | Plays | Per slate | Week W-L | Season W-L | Win % | Model | Market | Price | ROI | Price beats market |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Points Under 0.5 | 298 | 16.6 | 58-44 | 162-136 | 54.4% | 64.6% | 56.7% | 58.2% | -6.4% | 2.3% |
| Points Over 0.5 | 35 | 1.9 | 9-3 | 20-15 | 57.1% | 65.4% | 56.6% | 57.7% | -1.2% | 11.4% |
| SOG Over 1.5 | 114 | 6.0 | 26-10 | 70-44 | 61.4% | 64.6% | 55.5% | 56.0% | +9.3% | 46.5% |
| SOG Under 1.5 | 25 | 1.3 | 5-4 | 16-9 | 64.0% | 65.8% | 51.0% | 52.7% | +21.9% | 12.0% |

## Your searches this week (all books, then your four books)

The same searches on this week's plays only. All books = the best price quoted before the prediction at any book; your four books = BetOnline, Novig, Kalshi or Pinnacle. Plays differ between the two because the search's edge is measured against each scope's best price. These are the models' qualifying plays, not the wagers you placed (those are in the station dailies).

| Books | Search | Plays | W-L | Win % | Model | Market | Price | ROI | Price beats market |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| All books | Points Under 0.5 | 144 | 86-58 | 59.7% | 66.2% | 58.4% | 59.7% | +0.7% | 11.8% |
| All books | Points Over 0.5 | 12 | 9-3 | 75.0% | 63.1% | 55.2% | 55.6% | +33.9% | 33.3% |
| All books | SOG Over 1.5 | 43 | 31-12 | 72.1% | 65.0% | 56.2% | 56.7% | +26.8% | 51.2% |
| All books | SOG Under 1.5 | 22 | 15-7 | 68.2% | 66.4% | 52.5% | 53.2% | +29.2% | 36.4% |
| Your four books | Points Under 0.5 | 102 | 58-44 | 56.9% | 65.1% | 57.2% | 58.7% | -2.3% | 2.0% |
| Your four books | Points Over 0.5 | 12 | 9-3 | 75.0% | 63.1% | 55.2% | 55.9% | +32.9% | 16.7% |
| Your four books | SOG Over 1.5 | 36 | 26-10 | 72.2% | 64.8% | 55.9% | 56.3% | +27.8% | 58.3% |
| Your four books | SOG Under 1.5 | 9 | 5-4 | 55.6% | 65.8% | 50.6% | 51.9% | +9.1% | 22.2% |

## Week from zero: every prediction by EV band

Every priced prediction of the current models this week, both sides (the model's pick and the other side), no search settings, at the best price quoted before the prediction: all books, then your four books. EV = model probability x decimal price - 1, in 10-point bands. Cell = ROI per unit staked (plays). Below it, the current practice in the same bands: your searches' plays (four books) and your placed SOG and Points wagers (station dailies, EV from the station's No-Vig at the price taken).

| Source | Lane | Line | Side | <-40 | -40..-30 | -30..-20 | -20..-10 | -10..0 | 0..10 | 10..20 | 20..30 | 30..40 | 40..50 | 50..60 | 60+ | All |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| All books | points | 0.5 | OVER | -47% (24) | -7% (70) | -6% (142) | +1% (298) | -1% (362) | -6% (182) | +13% (59) | -16% (10) | +65% (2) |  |  |  | -2.3% (1149) |
| All books | points | 0.5 | UNDER |  |  | -10% (6) | -9% (110) | -5% (356) | -3% (421) | +4% (186) | -26% (53) | +3% (11) | -12% (3) |  | +20% (2) | -3.8% (1148) |
| All books | points | 1.5 | OVER | -27% (260) | -6% (139) | -15% (191) | -9% (143) | -5% (110) | -18% (61) | -2% (28) | -79% (16) | -100% (5) | -100% (5) | -100% (1) | -100% (1) | -16.8% (960) |
| All books | points | 1.5 | UNDER |  |  |  | -6% (5) | +1% (375) | +0% (463) | -16% (47) | +83% (2) |  |  |  |  | -0.2% (892) |
| All books | points | 2.5 | OVER | -36% (505) | +15% (95) | -61% (69) | +26% (48) | -100% (24) | +35% (18) | -100% (14) | -100% (8) | -100% (2) |  | -100% (2) | -100% (1) | -30.7% (786) |
| All books | points | 2.5 | UNDER |  |  |  |  | -0% (145) | -0% (169) | +25% (1) |  |  |  |  |  | -0.1% (315) |
| All books | sog | 1.5 | OVER | -76% (9) | +17% (19) | -18% (58) | +5% (113) | -10% (303) | -3% (277) | +9% (59) | +61% (5) | +250% (1) |  |  | +290% (1) | -4.0% (845) |
| All books | sog | 1.5 | UNDER | -48% (62) | -21% (61) | -30% (67) | -13% (146) | +2% (228) | -1% (178) | +11% (68) | +31% (23) | +18% (6) | +110% (1) |  |  | -7.3% (840) |
| All books | sog | 2.5 | OVER | -34% (50) | +27% (50) | -2% (80) | -11% (114) | -9% (222) | -8% (147) | +33% (56) | +23% (19) | -46% (4) | +125% (2) | -100% (1) |  | -3.4% (745) |
| All books | sog | 2.5 | UNDER |  | -100% (3) | -62% (22) | -5% (107) | -1% (300) | +6% (198) | -9% (30) | +9% (8) |  | -100% (1) |  |  | -2.0% (669) |
| All books | sog | 3.5 | OVER | -30% (146) | +39% (75) | -39% (108) | +9% (139) | -34% (122) | -0% (87) | +98% (38) | -38% (12) | -100% (8) | +88% (2) | -100% (1) | +1000% (1) | -6.7% (739) |
| All books | sog | 3.5 | UNDER |  |  | -7% (5) | -7% (85) | -5% (295) | -1% (89) | -13% (15) |  |  |  |  |  | -4.6% (489) |
| Your four books | points | 0.5 | OVER | -5% (6) | +30% (20) | -2% (73) | +0% (206) | +6% (281) | -1% (143) | +19% (39) | -25% (7) | -100% (1) |  |  |  | +3.2% (776) |
| Your four books | points | 0.5 | UNDER | +93% (1) |  | -22% (7) | -22% (66) | -5% (204) | -2% (301) | +0% (139) | -45% (45) | +32% (7) | -12% (3) | +135% (1) | -100% (1) | -6.3% (775) |
| Your four books | points | 1.5 | OVER | -4% (149) | -3% (118) | -19% (166) | -13% (124) | -2% (103) | +1% (53) | -16% (29) | -74% (13) | -100% (7) | -100% (3) | -100% (1) | -100% (1) | -11.0% (767) |
| Your four books | points | 1.5 | UNDER |  |  |  | -17% (7) | +1% (290) | -0% (414) | -14% (45) | +85% (1) |  |  |  |  | -0.5% (757) |
| Your four books | points | 2.5 | OVER | -59% (541) | +9% (76) | -40% (45) | +51% (40) | -83% (23) | +67% (12) | -100% (8) | -100% (6) | -100% (2) |  | -100% (1) | -100% (1) | -44.7% (755) |
| Your four books | points | 2.5 | UNDER |  |  |  |  | -0% (144) | -0% (165) | +25% (1) |  |  |  |  |  | -0.3% (310) |
| Your four books | sog | 1.5 | OVER | +3% (1) | +66% (6) | -45% (22) | +1% (79) | -10% (298) | +2% (229) | +11% (46) | +51% (4) |  |  |  |  | -3.2% (685) |
| Your four books | sog | 1.5 | UNDER | -53% (73) | -36% (77) | -16% (72) | +1% (119) | -10% (177) | +12% (113) | +12% (39) | +24% (8) | -1% (5) |  |  |  | -10.9% (683) |
| Your four books | sog | 2.5 | OVER | -35% (36) | +38% (47) | -3% (73) | -24% (130) | -6% (210) | -6% (133) | +43% (39) | -43% (14) | +212% (2) |  |  |  | -5.0% (684) |
| Your four books | sog | 2.5 | UNDER |  | -100% (4) | -56% (28) | -3% (116) | -1% (303) | +7% (173) | -19% (26) | +23% (4) | -100% (1) |  |  |  | -2.9% (655) |
| Your four books | sog | 3.5 | OVER | -11% (131) | -56% (86) | -14% (135) | -0% (144) | -37% (97) | +10% (52) | +111% (22) | -100% (7) | +215% (4) | -100% (2) |  |  | -13.2% (680) |
| Your four books | sog | 3.5 | UNDER |  |  | -10% (4) | -3% (60) | -3% (268) | -1% (85) | -17% (12) |  |  |  |  |  | -3.2% (429) |

Current practice in the same bands:

| Source | Lane | Line | Side | <-40 | -40..-30 | -30..-20 | -20..-10 | -10..0 | 0..10 | 10..20 | 20..30 | 30..40 | 40..50 | 50..60 | 60+ | All |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Searches (four books) | points | 0.5 | OVER |  |  |  |  |  | +63% (3) | +13% (8) | +100% (1) |  |  |  |  | +32.9% (12) |
| Searches (four books) | points | 0.5 | UNDER |  |  |  |  |  | -19% (44) | +10% (58) |  |  |  |  |  | -2.3% (102) |
| Searches (four books) | sog | 1.5 | OVER |  |  |  |  |  | -23% (4) | +27% (29) | +51% (4) |  |  |  |  | +24.4% (37) |
| Searches (four books) | sog | 1.5 | UNDER |  |  |  |  |  |  |  | +25% (6) | -23% (3) |  |  |  | +9.1% (9) |
| Placed wagers | points | 0.5 | OVER |  |  |  |  |  | +21% (3) | -47% (3) | +100% (1) |  |  |  |  | +3.1% (7) |
| Placed wagers | points | 0.5 | UNDER |  |  |  |  |  | -42% (5) | -30% (7) |  |  |  |  |  | -34.6% (12) |
| Placed wagers | sog | 1.5 | OVER |  |  |  |  |  | -23% (6) | +9% (19) | +6% (2) |  |  |  |  | +1.5% (27) |
| Placed wagers | sog | 1.5 | UNDER |  |  |  |  |  |  | -16% (2) | +46% (4) | +130% (1) |  |  |  | +40.5% (7) |

## Areas for improvement (season, segments with at least 40 picks)

Gap = actual win rate minus the model's average confidence in its pick. Negative means overconfident.

| Lane | Line | Side | Band | n | Win % | Predicted | Gap |
|---|---:|---|---|---:|---:|---:|---:|
| sog | 2.5 | OVER | .50-.55 | 100 | 40.0% | 52.4% | -12.4 pts |
| sog | 2.5 | OVER | .60-.70 | 118 | 56.8% | 64.3% | -7.5 pts |
| sog | 2.5 | OVER | .55-.60 | 71 | 50.7% | 57.7% | -7.0 pts |
| sog | 1.5 | OVER | .70-1.00 | 499 | 72.9% | 77.6% | -4.6 pts |
| points | 0.5 | UNDER | .40-.45 | 399 | 54.4% | 57.6% | -3.3 pts |
| points | 0.5 | UNDER | .45-.50 | 326 | 49.7% | 52.5% | -2.8 pts |
| sog | 2.5 | UNDER | .45-.50 | 154 | 56.5% | 52.8% | +3.7 pts |
| sog | 2.5 | UNDER | .40-.45 | 226 | 65.0% | 57.5% | +7.5 pts |
| sog | 3.5 | UNDER | .30-.40 | 156 | 73.1% | 65.3% | +7.8 pts |

Two-sided lines only (at least 40 picks):

| Lane | Line | Side | Band | n | Win % | Predicted | Gap |
|---|---:|---|---|---:|---:|---:|---:|
| sog | 2.5 | OVER | .50-.55 | 88 | 40.9% | 52.5% | -11.6 pts |
| sog | 2.5 | OVER | .60-.70 | 89 | 53.9% | 64.2% | -10.3 pts |
| sog | 1.5 | UNDER | .30-.40 | 353 | 56.9% | 64.2% | -7.3 pts |
| sog | 1.5 | UNDER | .00-.30 | 61 | 67.2% | 73.3% | -6.1 pts |
| sog | 2.5 | OVER | .55-.60 | 63 | 52.4% | 57.7% | -5.3 pts |
| points | 0.5 | UNDER | .00-.30 | 830 | 70.7% | 75.1% | -4.4 pts |
| sog | 2.5 | UNDER | .45-.50 | 141 | 57.4% | 52.8% | +4.6 pts |
| sog | 3.5 | UNDER | .30-.40 | 128 | 71.9% | 65.0% | +6.9 pts |
| sog | 2.5 | UNDER | .40-.45 | 200 | 64.5% | 57.5% | +7.0 pts |

## Improvement log

New this week: none. Still flagged: IMP-047, IMP-048, IMP-056, IMP-041, IMP-057, IMP-052, IMP-053, IMP-054, IMP-058, IMP-059, IMP-060, IMP-055. Open or in test: 22. Full log: `docs/nhl/model_improvement_log.md`.

## Data health

Latest player performance pulse: `NHL PULSE 2026-12-05: PASS | 4 lanes verified | new transitions 43353 | invalid evidence 0 | invalid identities 0 | hash mismatches 0 | missing files 0`

## Not yet covered

- Closing-line value.
- Moneyline and Puck Line probability quality (W-L only above).
