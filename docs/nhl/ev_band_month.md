# NHL EV bands by month — month ending 2026-12-05

Month = past 4 weeks, 11-08 to 12-05; season = since each current model's start (weeks 10-25 to 12-05*). Monthly reviews run every fourth Sunday; next month ends 2027-01-02.

Every priced prediction of the current production models on market lines (2+ books price both sides before the prediction), both sides, no search settings, at the best price quoted before the prediction. EV = model probability x decimal price - 1, 10-point bands, negative bands included; Over and Under under each band; All = best price at all books, Four = best price at your four books. Cell = ROI % per unit staked (plays); – = no plays. Above each table: the books that gave a best price used in it. Thin lines (fewer than 2 books, mostly alternate lines) are kept in `ev_band_weeks.csv`. * includes SOG V2's rescored predictions (same fit, before its first published slate on 2026-11-15). Points start with the current model (2026-11-17); Saves with theirs (2026-11-02), all goalie lines pooled. Rebuilt by the weekly evaluation in a month-ending week.

## Findings to review

Decision: KEEP, TRY, WATCH or REJECT; PENDING until you decide. Change it in `backend/nhl/config/nhl_weekly_review_register_v1.json`. Cell = ROI % (plays), market lines. Baseline: week ending 2026-12-05; decisions start at the 2026-12-13 review.

| Id | Decision | Finding | Books | month | season | Source | Note |
|---|---|---|---|---:|---:|---|---|
| F7 | PENDING | SOG 3.5 Over at EV -10 to +10 wins | All | +12.4 (245) | +12.1 (330) | EV band grid 2026-12-05 | Proposed TRY. Long prices; on paper only. |
| F7 | PENDING | SOG 3.5 Over at EV -10 to +10 wins | Four | +5.1 (238) | +4.9 (317) | EV band grid 2026-12-05 | Proposed TRY. Long prices; on paper only. |
| F5 | PENDING | Points 0.5 Over at EV +10 to +20 wins | All | +9.9 (130) | +9.9 (130) | EV band grid 2026-12-05 | Proposed WATCH. Stronger at all books than at the four. |
| F5 | PENDING | Points 0.5 Over at EV +10 to +20 wins | Four | +4.4 (101) | +4.4 (101) | EV band grid 2026-12-05 | Proposed WATCH. Stronger at all books than at the four. |
| F3 | PENDING | SOG 1.5 Over at EV +20 to +30 loses (skip) | Four | -12.4 (31) | -12.5 (40) | EV band grid 2026-12-05 | Proposed TRY. Skip rule on paper; few plays (40 season at the four). |
| F3 | PENDING | SOG 1.5 Over at EV +20 to +30 loses (skip) | All | -15.7 (34) | -18.0 (45) | EV band grid 2026-12-05 | Proposed TRY. Skip rule on paper; few plays (40 season at the four). |
| F8 | PENDING | SOG 2.5 Over at EV +20 to +30 wins | All | +9.9 (47) | +18.3 (62) | EV band grid 2026-12-05 | Proposed WATCH. All books only; few plays. |
| F8 | PENDING | SOG 2.5 Over at EV +20 to +30 wins | Four | -0.7 (32) | -3.6 (45) | EV band grid 2026-12-05 | Proposed WATCH. All books only; few plays. |
| F2 | PENDING | SOG 1.5 at EV -10 to 0 wins (both sides) | Four | -3.7 (1448) | -3.5 (2028) | 12-01 review (P2.73) | Proposed REJECT. Held only at the 1 pm all-books price; at the price before the prediction it is flat at all books and loses at the four. |
| F2 | PENDING | SOG 1.5 at EV -10 to 0 wins (both sides) | All | -1.1 (1431) | -0.3 (2008) | 12-01 review (P2.73) | Proposed REJECT. Held only at the 1 pm all-books price; at the price before the prediction it is flat at all books and loses at the four. |
| F6 | PENDING | SOG 2.5 Under at EV 0 to +10 wins | Four | +4.0 (372) | +5.1 (513) | weekly grid 2026-12-05 (+5.1%) | Proposed WATCH. Small edge at both scopes; the next band (+10 to +20) loses at the four. |
| F6 | PENDING | SOG 2.5 Under at EV 0 to +10 wins | All | +4.1 (503) | +3.6 (693) | weekly grid 2026-12-05 (+5.1%) | Proposed WATCH. Small edge at both scopes; the next band (+10 to +20) loses at the four. |
| F1 | PENDING | SOG 1.5 Under at EV +10 to +30 wins | Four | +16.3 (180) | +14.9 (260) | EV band grid 2026-12-05 | Proposed KEEP. Holds in the month and the season at both scopes. |
| F1 | PENDING | SOG 1.5 Under at EV +10 to +30 wins | All | +9.6 (319) | +9.3 (457) | EV band grid 2026-12-05 | Proposed KEEP. Holds in the month and the season at both scopes. |
| F4 | PENDING | Points 0.5 Under at EV +20 and up loses | Four | -23.8 (119) | -23.8 (119) | EV band grid 2026-12-05 | Proposed WATCH. Model expects too few points (P2.99, P2.103); fix on the model side, not a skip rule. |
| F4 | PENDING | Points 0.5 Under at EV +20 and up loses | All | -21.9 (145) | -21.9 (145) | EV band grid 2026-12-05 | Proposed WATCH. Model expects too few points (P2.99, P2.103); fix on the model side, not a skip rule. |

## Every EV band

### points 0.5

All books: Bally Bet, BetMGM, BetOnline, BetOpenly, BetRivers, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Hard Rock, Kalshi, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Kalshi, Novig, Pinnacle.

| Side | EV | All month | All season | Four month | Four season |
|---|---|---:|---:|---:|---:|
| Over | below −40 | -21.6 (14) | -21.6 (14) | -8.1 (13) | -8.1 (13) |
| Over | −40 to −30 | +11.7 (52) | +11.7 (52) | +4.2 (51) | +4.2 (51) |
| Over | −30 to −20 | +0.4 (208) | +0.4 (208) | +0.1 (200) | +0.1 (200) |
| Over | −20 to −10 | +6.5 (588) | +6.5 (588) | +5.2 (593) | +5.2 (593) |
| Over | −10 to 0 | -5.9 (970) | -5.9 (970) | -5.5 (924) | -5.5 (924) |
| Over | 0 to +10 | +3.1 (492) | +3.1 (492) | +4.7 (453) | +4.7 (453) |
| Over | +10 to +20 | +9.9 (130) | +9.9 (130) | +4.4 (101) | +4.4 (101) |
| Over | +20 to +30 | -46.8 (16) | -46.8 (16) | -23.1 (11) | -23.1 (11) |
| Over | +30 to +40 | +42.8 (4) | +42.8 (4) | -19.7 (3) | -19.7 (3) |
| Over | +50 to +60 | +148.0 (1) | +148.0 (1) | +144.0 (1) | +144.0 (1) |
| Under | below −40 | -100.0 (1) | -100.0 (1) | -100.0 (1) | -100.0 (1) |
| Under | −40 to −30 | +67.5 (2) | +67.5 (2) | +4.5 (6) | +4.5 (6) |
| Under | −30 to −20 | -10.8 (20) | -10.8 (20) | +2.9 (24) | +2.9 (24) |
| Under | −20 to −10 | -9.2 (170) | -9.2 (170) | -17.3 (195) | -17.3 (195) |
| Under | −10 to 0 | -4.5 (696) | -4.5 (696) | -5.6 (714) | -5.6 (714) |
| Under | 0 to +10 | +0.6 (979) | +0.6 (979) | +1.2 (909) | +1.2 (909) |
| Under | +10 to +20 | +0.4 (462) | +0.4 (462) | -2.6 (376) | -2.6 (376) |
| Under | +20 to +30 | -26.2 (108) | -26.2 (108) | -29.6 (92) | -29.6 (92) |
| Under | +30 to +40 | -5.0 (24) | -5.0 (24) | -10.6 (17) | -10.6 (17) |
| Under | +40 to +50 | -34.9 (9) | -34.9 (9) | -2.3 (6) | -2.3 (6) |
| Under | +50 to +60 | -100.0 (1) | -100.0 (1) | +17.5 (2) | +17.5 (2) |
| Under | +60 and up | +62.3 (3) | +62.3 (3) | +23.5 (2) | +23.5 (2) |

### points 1.5

All books: Bally Bet, BetMGM, BetOnline, BetRivers, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Hard Rock, Kalshi, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Kalshi, Novig, Pinnacle.

| Side | EV | All month | All season | Four month | Four season |
|---|---|---:|---:|---:|---:|
| Over | below −40 | -23.2 (363) | -23.2 (363) | -23.0 (434) | -23.0 (434) |
| Over | −40 to −30 | -9.2 (333) | -9.2 (333) | -9.2 (377) | -9.2 (377) |
| Over | −30 to −20 | -18.8 (468) | -18.8 (468) | -31.0 (477) | -31.0 (477) |
| Over | −20 to −10 | -9.7 (417) | -9.7 (417) | -9.5 (398) | -9.5 (398) |
| Over | −10 to 0 | -16.2 (312) | -16.2 (312) | 0.0 (286) | 0.0 (286) |
| Over | 0 to +10 | +21.9 (177) | +21.9 (177) | +4.5 (139) | +4.5 (139) |
| Over | +10 to +20 | -11.8 (84) | -11.8 (84) | -0.7 (68) | -0.7 (68) |
| Over | +20 to +30 | +3.8 (41) | +3.8 (41) | -51.0 (27) | -51.0 (27) |
| Over | +30 to +40 | -13.6 (22) | -13.6 (22) | -100.0 (12) | -100.0 (12) |
| Over | +40 to +50 | +30.0 (6) | +30.0 (6) | -100.0 (3) | -100.0 (3) |
| Over | +50 to +60 | -100.0 (3) | -100.0 (3) | -100.0 (1) | -100.0 (1) |
| Over | +60 and up | +80.0 (5) | +80.0 (5) | -100.0 (2) | -100.0 (2) |
| Under | −30 to −20 | +51.5 (1) | +51.5 (1) | +52.7 (2) | +52.7 (2) |
| Under | −20 to −10 | +1.3 (21) | +1.3 (21) | -2.5 (38) | -2.5 (38) |
| Under | −10 to 0 | -1.1 (803) | -1.1 (803) | -2.0 (824) | -2.0 (824) |
| Under | 0 to +10 | +0.3 (1306) | +0.3 (1306) | +0.3 (1231) | +0.3 (1231) |
| Under | +10 to +20 | -5.2 (89) | -5.2 (89) | -7.7 (85) | -7.7 (85) |
| Under | +20 to +30 | +0.1 (10) | +0.1 (10) | +12.0 (7) | +12.0 (7) |
| Under | +30 to +40 | +90.9 (1) | +90.9 (1) | – | – |

### points 2.5

All books: Bally Bet, BetOnline, BetRivers, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Kalshi, Novig, ProphetX.  
Four books: BetOnline, Kalshi, Novig.

| Side | EV | All month | All season | Four month | Four season |
|---|---|---:|---:|---:|---:|
| Over | below −40 | -37.3 (212) | -37.3 (212) | -35.6 (223) | -35.6 (223) |
| Over | −40 to −30 | +7.9 (132) | +7.9 (132) | -3.3 (132) | -3.3 (132) |
| Over | −30 to −20 | +8.8 (98) | +8.8 (98) | +18.6 (95) | +18.6 (95) |
| Over | −20 to −10 | -24.6 (81) | -24.6 (81) | -20.7 (75) | -20.7 (75) |
| Over | −10 to 0 | -19.5 (44) | -19.5 (44) | -26.0 (45) | -26.0 (45) |
| Over | 0 to +10 | -38.0 (23) | -38.0 (23) | -52.4 (21) | -52.4 (21) |
| Over | +10 to +20 | -61.5 (20) | -61.5 (20) | -59.5 (19) | -59.5 (19) |
| Over | +20 to +30 | -100.0 (7) | -100.0 (7) | -100.0 (8) | -100.0 (8) |
| Over | +30 to +40 | -100.0 (4) | -100.0 (4) | -100.0 (3) | -100.0 (3) |
| Over | +50 to +60 | -100.0 (3) | -100.0 (3) | -100.0 (3) | -100.0 (3) |
| Under | −20 to −10 | +14.3 (2) | +14.3 (2) | +12.0 (3) | +12.0 (3) |
| Under | −10 to 0 | +0.2 (226) | +0.2 (226) | -0.2 (234) | -0.2 (234) |
| Under | 0 to +10 | -0.6 (392) | -0.6 (392) | -0.8 (381) | -0.8 (381) |
| Under | +10 to +20 | +28.4 (4) | +28.4 (4) | +28.4 (4) | +28.4 (4) |

### saves (all lines)

All books: BetMGM, BetOnline, BetOpenly, Bovada, Caesars, Courtside, DraftKings, ESPN BET, FanDuel, Fliff, Hard Rock, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Novig, Pinnacle.

| Side | EV | All month | All season | Four month | Four season |
|---|---|---:|---:|---:|---:|
| Over | below −40 | – | -100.0 (1) | -100.0 (1) | -100.0 (1) |
| Over | −40 to −30 | +6.2 (12) | +5.5 (18) | +5.3 (12) | +5.8 (19) |
| Over | −30 to −20 | -22.3 (64) | -22.4 (85) | -26.1 (70) | -22.1 (90) |
| Over | −20 to −10 | -7.4 (155) | -3.9 (193) | -5.6 (133) | -2.0 (172) |
| Over | −10 to 0 | +10.8 (106) | +13.7 (123) | +3.6 (84) | +6.4 (95) |
| Over | 0 to +10 | -52.7 (30) | -36.1 (33) | -71.8 (21) | -71.8 (21) |
| Over | +10 to +20 | -100.0 (4) | -100.0 (4) | -100.0 (3) | -100.0 (3) |
| Over | +20 to +30 | +135.7 (3) | +135.7 (3) | +98.5 (2) | +98.5 (2) |
| Over | +30 to +40 | -100.0 (1) | -100.0 (1) | – | – |
| Under | below −40 | – | – | +3.1 (1) | +3.1 (1) |
| Under | −40 to −30 | -100.0 (1) | -100.0 (1) | -65.6 (3) | -65.6 (3) |
| Under | −30 to −20 | – | – | +21.2 (4) | +21.2 (4) |
| Under | −20 to −10 | +66.0 (7) | +66.0 (7) | +22.8 (13) | +22.8 (13) |
| Under | −10 to 0 | +22.5 (56) | +14.0 (63) | +18.1 (61) | +12.8 (68) |
| Under | 0 to +10 | -3.0 (139) | -7.9 (165) | -6.3 (120) | -9.7 (151) |
| Under | +10 to +20 | +1.1 (134) | +0.8 (170) | +11.8 (97) | +9.6 (123) |
| Under | +20 to +30 | +5.1 (35) | +5.3 (48) | -2.3 (16) | +2.4 (21) |
| Under | +30 to +40 | +91.0 (2) | +58.8 (6) | +87.7 (1) | +87.7 (1) |
| Under | +40 to +50 | +186.0 (1) | +186.0 (1) | – | – |

### sog 1.5

All books: Bally Bet, BetMGM, BetOnline, BetOpenly, BetRivers, Bovada, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Fliff, Hard Rock, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Novig, Pinnacle.

| Side | EV | All month | All season | Four month | Four season |
|---|---|---:|---:|---:|---:|
| Over | below −40 | -47.5 (4) | -33.5 (10) | -100.0 (2) | -50.0 (5) |
| Over | −40 to −30 | -30.1 (25) | -20.3 (39) | -29.4 (16) | -9.9 (25) |
| Over | −30 to −20 | -37.8 (84) | -22.0 (132) | -45.3 (77) | -31.7 (123) |
| Over | −20 to −10 | +0.4 (266) | -0.1 (389) | +1.9 (266) | +0.4 (386) |
| Over | −10 to 0 | +2.8 (683) | +0.3 (962) | -1.0 (737) | -2.8 (1020) |
| Over | 0 to +10 | +3.4 (831) | -0.5 (1131) | +4.4 (765) | -0.3 (1032) |
| Over | +10 to +20 | +0.8 (275) | -0.1 (368) | -1.0 (222) | +0.4 (303) |
| Over | +20 to +30 | -15.7 (34) | -18.0 (45) | -12.4 (31) | -12.5 (40) |
| Over | +30 to +40 | 0.0 (5) | +11.5 (6) | -23.3 (3) | -23.3 (3) |
| Over | +40 to +50 | – | -100.0 (1) | – | – |
| Over | +60 and up | +290.0 (1) | +290.0 (1) | – | – |
| Under | below −40 | +22.5 (2) | -18.3 (3) | -53.3 (51) | -51.8 (57) |
| Under | −40 to −30 | -30.9 (20) | -23.7 (27) | -40.2 (57) | -34.4 (67) |
| Under | −30 to −20 | -16.6 (117) | -14.1 (151) | -15.9 (171) | -12.9 (217) |
| Under | −20 to −10 | -5.3 (440) | -2.4 (591) | -3.9 (499) | -1.6 (678) |
| Under | −10 to 0 | -4.6 (748) | -0.9 (1046) | -6.5 (711) | -4.3 (1008) |
| Under | 0 to +10 | -1.9 (548) | -3.0 (780) | -7.9 (423) | -6.8 (596) |
| Under | +10 to +20 | +4.9 (249) | +4.8 (350) | +12.8 (150) | +13.4 (216) |
| Under | +20 to +30 | +26.3 (70) | +24.1 (107) | +33.8 (30) | +22.6 (44) |
| Under | +30 to +40 | +35.7 (11) | +29.9 (24) | +43.8 (5) | +32.7 (7) |
| Under | +40 to +50 | +110.0 (1) | +43.3 (3) | – | – |
| Under | +50 to +60 | +120.0 (1) | +120.0 (1) | +104.0 (1) | +104.0 (1) |
| Under | +60 and up | +117.0 (1) | +117.0 (1) | – | – |

### sog 2.5

All books: Bally Bet, BetMGM, BetOnline, BetOpenly, BetRivers, Bovada, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Fliff, Hard Rock, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Novig, Pinnacle.

| Side | EV | All month | All season | Four month | Four season |
|---|---|---:|---:|---:|---:|
| Over | below −40 | -31.2 (8) | -23.3 (11) | -39.7 (9) | -19.8 (14) |
| Over | −40 to −30 | -25.6 (30) | -4.8 (39) | -25.3 (35) | -9.5 (47) |
| Over | −30 to −20 | +11.1 (75) | +10.7 (99) | +10.6 (91) | +0.8 (124) |
| Over | −20 to −10 | -8.6 (230) | -8.6 (326) | -10.2 (269) | -7.5 (375) |
| Over | −10 to 0 | -1.4 (491) | -0.6 (674) | -4.9 (505) | -3.4 (690) |
| Over | 0 to +10 | -11.8 (430) | -6.8 (611) | -11.4 (406) | -7.6 (586) |
| Over | +10 to +20 | -1.2 (169) | -0.1 (234) | -1.9 (136) | +5.6 (184) |
| Over | +20 to +30 | +9.9 (47) | +18.3 (62) | -0.7 (32) | -3.6 (45) |
| Over | +30 to +40 | +34.5 (11) | +18.3 (18) | +146.7 (6) | +64.4 (9) |
| Over | +40 to +50 | – | -100.0 (2) | – | – |
| Over | +50 to +60 | -100.0 (1) | -100.0 (1) | -100.0 (1) | -100.0 (1) |
| Under | below −40 | – | – | -82.8 (6) | -82.8 (6) |
| Under | −40 to −30 | – | -100.0 (1) | -33.5 (32) | -38.1 (36) |
| Under | −30 to −20 | -32.5 (11) | -30.1 (23) | -24.4 (53) | -18.6 (69) |
| Under | −20 to −10 | +0.6 (187) | +0.9 (250) | -1.1 (266) | -2.6 (355) |
| Under | −10 to 0 | +1.4 (617) | -1.7 (865) | -0.3 (612) | -3.1 (862) |
| Under | 0 to +10 | +4.1 (503) | +3.6 (693) | +4.0 (372) | +5.1 (513) |
| Under | +10 to +20 | +6.3 (144) | +7.4 (201) | -6.6 (103) | -9.4 (140) |
| Under | +20 to +30 | +4.9 (27) | -15.2 (40) | +14.9 (10) | -6.2 (16) |
| Under | +30 to +40 | -100.0 (2) | -41.0 (3) | -100.0 (2) | -100.0 (2) |
| Under | +40 to +50 | -100.0 (1) | -100.0 (1) | – | – |

### sog 3.5

All books: Bally Bet, BetMGM, BetOnline, BetOpenly, BetRivers, Bovada, Caesars, Courtside, DraftKings, ESPN BET, Fanatics, FanDuel, Hard Rock, Novig, Pinnacle, ProphetX.  
Four books: BetOnline, Novig, Pinnacle.

| Side | EV | All month | All season | Four month | Four season |
|---|---|---:|---:|---:|---:|
| Over | below −40 | +25.0 (4) | -16.7 (6) | -16.7 (6) | -50.0 (10) |
| Over | −40 to −30 | +55.0 (21) | +42.5 (28) | +14.8 (32) | +12.4 (39) |
| Over | −30 to −20 | -37.5 (61) | -29.1 (78) | -41.1 (77) | -31.1 (99) |
| Over | −20 to −10 | -27.6 (122) | -24.9 (157) | -8.6 (124) | -9.3 (165) |
| Over | −10 to 0 | +12.5 (144) | +10.3 (199) | +15.3 (143) | +10.0 (198) |
| Over | 0 to +10 | +12.2 (101) | +14.8 (131) | -10.2 (95) | -3.6 (119) |
| Over | +10 to +20 | -13.3 (38) | +14.6 (54) | -13.3 (25) | +42.1 (39) |
| Over | +20 to +30 | +26.8 (14) | +13.5 (20) | -58.3 (6) | -68.8 (8) |
| Over | +30 to +40 | -100.0 (3) | +42.5 (4) | -100.0 (1) | -100.0 (1) |
| Over | +40 to +50 | -100.0 (3) | -100.0 (3) | -100.0 (2) | -100.0 (3) |
| Over | +50 to +60 | +800.0 (1) | +350.0 (2) | +800.0 (1) | +800.0 (1) |
| Over | +60 and up | -100.0 (1) | -100.0 (1) | -100.0 (1) | -100.0 (1) |
| Under | −40 to −30 | – | – | +3.1 (1) | +3.1 (1) |
| Under | −30 to −20 | – | -13.0 (2) | -7.2 (5) | -30.1 (9) |
| Under | −20 to −10 | +8.9 (26) | +0.6 (37) | -6.8 (87) | -8.3 (113) |
| Under | −10 to 0 | -6.2 (263) | -8.2 (336) | -4.8 (233) | -5.3 (300) |
| Under | 0 to +10 | +2.5 (158) | +3.9 (216) | -4.0 (126) | -2.3 (171) |
| Under | +10 to +20 | +4.8 (60) | +2.0 (81) | +5.5 (37) | -1.9 (51) |
| Under | +20 to +30 | +72.4 (5) | +43.7 (9) | +120.0 (1) | +120.0 (1) |
| Under | +30 to +40 | +135.0 (1) | +92.5 (2) | +135.0 (1) | +135.0 (1) |

