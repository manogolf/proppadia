# NHL EV bands by week — week ending 2026-12-05

Current week = 11-29 to 12-05; last week = 11-22 to 11-28; past 4 weeks = 11-08 to 12-05* (review weeks run Sunday to Saturday, reviewed Sunday).

Every priced prediction of the current production models on market lines (2+ books price both sides before the prediction), both sides, no search settings, at the best price quoted before the prediction. EV = model probability x decimal price - 1, 10-point bands, negative bands included; Over and Under under each band; All = best price at all books, Four = best price at your four books. Cell = ROI % per unit staked (plays); – = no plays. Thin lines (fewer than 2 books, mostly alternate lines) are kept in `ev_band_weeks.csv`. * includes SOG V2's rescored predictions (same fit, before its first published slate on 2026-11-15). Points start with the current model (2026-11-17). Rebuilt by the weekly evaluation; the monthly view (`ev_band_month.md`) every fourth Sunday.

## Findings to review

Decision: KEEP, TRY, WATCH or REJECT ("proposed" until you decide). Change it in `backend/nhl/config/nhl_weekly_review_register_v1.json`. Cell = ROI % (plays), market lines.

| Id | Decision | Finding | Books | last week | current week | past 4 weeks | Source | Note |
|---|---|---|---|---:|---:|---:|---|---|
| F1 | KEEP (proposed 2026-12-06) | SOG 1.5 Under at EV +10 to +30 wins | Four | -4.0 (35) | +16.6 (46) | +16.3 (180) | EV band grid 2026-12-05 | Holds in the month and the season at both scopes. |
| F1 | KEEP (proposed 2026-12-06) | SOG 1.5 Under at EV +10 to +30 wins | All | +13.5 (66) | +17.5 (75) | +9.6 (319) | EV band grid 2026-12-05 | Holds in the month and the season at both scopes. |
| F2 | REJECT (proposed 2026-12-06) | SOG 1.5 at EV -10 to 0 wins (both sides) | Four | -5.9 (357) | -8.0 (336) | -3.7 (1448) | 12-01 review (P2.73) | Held only at the 1 pm all-books price; at the price before the prediction it is flat at all books and loses at the four. |
| F2 | REJECT (proposed 2026-12-06) | SOG 1.5 at EV -10 to 0 wins (both sides) | All | -2.9 (372) | -0.8 (320) | -1.1 (1431) | 12-01 review (P2.73) | Held only at the 1 pm all-books price; at the price before the prediction it is flat at all books and loses at the four. |
| F3 | TRY (proposed 2026-12-06) | SOG 1.5 Over at EV +20 to +30 loses (skip) | Four | +29.6 (8) | +50.6 (4) | -12.4 (31) | EV band grid 2026-12-05 | Skip rule on paper; few plays (40 season at the four). |
| F3 | TRY (proposed 2026-12-06) | SOG 1.5 Over at EV +20 to +30 loses (skip) | All | +24.0 (10) | +61.3 (5) | -15.7 (34) | EV band grid 2026-12-05 | Skip rule on paper; few plays (40 season at the four). |
| F4 | WATCH (proposed 2026-12-06) | Points 0.5 Under at EV +20 and up loses | Four | -5.5 (31) | -31.8 (57) | -23.8 (119) | EV band grid 2026-12-05 | Model expects too few points (P2.99, P2.103); fix on the model side, not a skip rule. |
| F4 | WATCH (proposed 2026-12-06) | Points 0.5 Under at EV +20 and up loses | All | -21.7 (38) | -20.3 (68) | -21.9 (145) | EV band grid 2026-12-05 | Model expects too few points (P2.99, P2.103); fix on the model side, not a skip rule. |
| F5 | WATCH (proposed 2026-12-06) | Points 0.5 Over at EV +10 to +20 wins | All | +8.5 (37) | +14.9 (49) | +9.9 (130) | EV band grid 2026-12-05 | Stronger at all books than at the four. |
| F5 | WATCH (proposed 2026-12-06) | Points 0.5 Over at EV +10 to +20 wins | Four | -6.3 (27) | +18.7 (39) | +4.4 (101) | EV band grid 2026-12-05 | Stronger at all books than at the four. |
| F6 | WATCH (proposed 2026-12-06) | SOG 2.5 Under at EV 0 to +10 wins | Four | +6.1 (78) | +19.7 (94) | +4.0 (372) | weekly grid 2026-12-05 (+5.1%) | Small edge at both scopes; the next band (+10 to +20) loses at the four. |
| F6 | WATCH (proposed 2026-12-06) | SOG 2.5 Under at EV 0 to +10 wins | All | +8.9 (115) | +15.7 (118) | +4.1 (503) | weekly grid 2026-12-05 (+5.1%) | Small edge at both scopes; the next band (+10 to +20) loses at the four. |
| F7 | TRY (proposed 2026-12-06) | SOG 3.5 Over at EV -10 to +10 wins | All | +40.0 (52) | -5.9 (34) | +12.4 (245) | EV band grid 2026-12-05 | Long prices; on paper only. |
| F7 | TRY (proposed 2026-12-06) | SOG 3.5 Over at EV -10 to +10 wins | Four | -7.5 (47) | -1.4 (31) | +5.1 (238) | EV band grid 2026-12-05 | Long prices; on paper only. |
| F8 | WATCH (proposed 2026-12-06) | SOG 2.5 Over at EV +20 to +30 wins | All | +58.3 (10) | +3.5 (8) | +9.9 (47) | EV band grid 2026-12-05 | All books only; few plays. |
| F8 | WATCH (proposed 2026-12-06) | SOG 2.5 Over at EV +20 to +30 wins | Four | +68.2 (6) | -10.7 (6) | -0.7 (32) | EV band grid 2026-12-05 | All books only; few plays. |

## Tests, shadows and backlog items to review

| Backlog | Item | Kind | Status | Check |
|---|---|---|---|---|
| P2.74, P2.89, P2.92 | SOG candidate shadows SOG_MEM_ROLE, SOG_MR_LINEUP, SOG_MR_LINEUP_OUT | shadow | running | daily log loss x1000 vs V2; weekly |
| P2.58, P2.96, P2.106 | Points candidate shadows MRL, B23, LONG | shadow | running | daily log loss vs production; weekly |
| P2.98 | Skip plays the market moved 1+ point against (SOG from 12-01, Points from 12-02) | forward test | counting | weekly, tmp/roi/toward.py |
| P2.90 | SOG market moved 3+ points toward our side | forward test | counting | weekly, tmp/roi/toward.py |
| P2.76 | Short-NHL-stint SOG 2.5 paper rules | paper test | counting | decide at 250 counted Under plays |
| P2.118 | Points 6.5 game-total Unders | station test | counting | daily line; weekly |
| P2.43 | Plus-money picks | collection | collecting | weekly |
| P2.49 | Hot-streak tag | watch | watch | weekly |
| P2.95 | SOG players whose disagreements with the market keep losing | lead | lean, no decision | decide try or reject |
| P2.116 | Novig live maker, one line | live trial | running | weekly fills and P/L |
| P2.47, P2.64, P2.65 | Trials: NHL.com lineups, Daily Faceoff lines, Novig order books | trial | running to 2026-12-31 | keep or stop at 12-31 |
| P2.35 | Puck Line lane keep or drop | decision | due early December | decide |
| P2.63 | Same-team stacked plays and opponent defence | decision | deferred past the 11-28/11-30 reviews | decide |

## Every EV band

### points 0.5

| EV | Side | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| below −40 | Over | -9.0 (5) | -40.5 (6) | -21.6 (14) | +11.3 (4) | +13.6 (5) | -8.1 (13) |
| below −40 | Under | -100.0 (1) | – | -100.0 (1) | -100.0 (1) | – | -100.0 (1) |
| −40 to −30 | Over | +43.9 (16) | +7.8 (26) | +11.7 (52) | +14.7 (16) | +29.8 (20) | +4.2 (51) |
| −40 to −30 | Under | +67.5 (2) | – | +67.5 (2) | +25.4 (5) | – | +4.5 (6) |
| −30 to −20 | Over | -14.3 (56) | -5.7 (85) | +0.4 (208) | -13.4 (62) | -1.9 (73) | +0.1 (200) |
| −30 to −20 | Under | +31.7 (8) | -9.5 (6) | -10.8 (20) | +44.0 (10) | -22.5 (7) | +2.9 (24) |
| −20 to −10 | Over | +4.7 (208) | 0.0 (223) | +6.5 (588) | -0.7 (223) | +0.7 (205) | +5.2 (593) |
| −20 to −10 | Under | -2.9 (53) | -13.4 (69) | -9.2 (170) | -17.3 (70) | -22.5 (66) | -17.3 (195) |
| −10 to 0 | Over | -16.1 (360) | +5.6 (309) | -5.9 (970) | -15.2 (351) | +6.0 (281) | -5.5 (924) |
| −10 to 0 | Under | -2.9 (239) | -4.1 (210) | -4.5 (696) | -2.8 (245) | -4.5 (204) | -5.6 (714) |
| 0 to +10 | Over | +2.1 (178) | -1.7 (158) | +3.1 (492) | +5.9 (163) | -1.0 (143) | +4.7 (453) |
| 0 to +10 | Under | +10.0 (349) | -2.6 (344) | +0.6 (979) | +12.4 (343) | -1.9 (301) | +1.2 (909) |
| +10 to +20 | Over | +8.5 (37) | +14.9 (49) | +9.9 (130) | -6.3 (27) | +18.7 (39) | +4.4 (101) |
| +10 to +20 | Under | +4.1 (174) | +0.9 (169) | +0.4 (462) | -4.4 (143) | +0.1 (139) | -2.6 (376) |
| +20 to +30 | Over | -100.0 (2) | -34.0 (8) | -46.8 (16) | -100.0 (1) | -25.3 (7) | -23.1 (11) |
| +20 to +30 | Under | -34.6 (30) | -27.3 (52) | -26.2 (108) | -8.6 (27) | -45.2 (45) | -29.6 (92) |
| +30 to +40 | Over | +141.0 (1) | +65.0 (2) | +42.8 (4) | +141.0 (1) | -100.0 (1) | -19.7 (3) |
| +30 to +40 | Under | +53.4 (5) | +3.4 (11) | -5.0 (24) | +117.0 (1) | +32.4 (7) | -10.6 (17) |
| +40 to +50 | Under | -100.0 (1) | -12.3 (3) | -34.9 (9) | -100.0 (1) | -12.3 (3) | -2.3 (6) |
| +50 to +60 | Over | +148.0 (1) | – | +148.0 (1) | +144.0 (1) | – | +144.0 (1) |
| +50 to +60 | Under | -100.0 (1) | – | -100.0 (1) | -100.0 (1) | +135.0 (1) | +17.5 (2) |
| +60 and up | Under | +147.0 (1) | +20.0 (2) | +62.3 (3) | +147.0 (1) | -100.0 (1) | +23.5 (2) |

### points 1.5

| EV | Side | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| below −40 | Over | -58.1 (117) | +9.3 (133) | -23.2 (363) | -51.1 (158) | +4.8 (137) | -23.0 (434) |
| −40 to −30 | Over | -21.7 (130) | -10.0 (112) | -9.2 (333) | -32.6 (141) | -0.3 (115) | -9.2 (377) |
| −30 to −20 | Over | -50.4 (171) | -13.0 (161) | -18.8 (468) | -51.3 (179) | -18.2 (165) | -31.0 (477) |
| −30 to −20 | Under | +51.5 (1) | – | +51.5 (1) | +52.7 (2) | – | +52.7 (2) |
| −20 to −10 | Over | -31.1 (157) | -9.6 (129) | -9.7 (417) | -29.4 (143) | -10.6 (121) | -9.5 (398) |
| −20 to −10 | Under | +1.2 (12) | -10.8 (4) | +1.3 (21) | -1.4 (25) | -17.0 (7) | -2.5 (38) |
| −10 to 0 | Over | -27.6 (110) | -8.8 (100) | -16.2 (312) | -3.6 (104) | -11.9 (100) | 0.0 (286) |
| −10 to 0 | Under | -2.5 (293) | +1.9 (261) | -1.1 (803) | -4.6 (302) | +1.6 (274) | -2.0 (824) |
| 0 to +10 | Over | +39.7 (66) | -6.8 (54) | +21.9 (177) | +40.4 (45) | +2.6 (52) | +4.5 (139) |
| 0 to +10 | Under | +5.4 (474) | 0.0 (425) | +0.3 (1306) | +6.0 (424) | -0.3 (412) | +0.3 (1231) |
| +10 to +20 | Over | +6.4 (28) | +5.3 (26) | -11.8 (84) | +54.2 (21) | -6.6 (26) | -0.7 (68) |
| +10 to +20 | Under | +16.9 (23) | -15.7 (47) | -5.2 (89) | +10.2 (20) | -14.2 (45) | -7.7 (85) |
| +20 to +30 | Over | +180.2 (14) | -74.4 (13) | +3.8 (41) | -64.1 (9) | -72.2 (12) | -51.0 (27) |
| +20 to +30 | Under | +14.6 (3) | +83.5 (2) | +0.1 (10) | +29.9 (1) | +85.5 (1) | +12.0 (7) |
| +30 to +40 | Over | -100.0 (8) | -100.0 (5) | -13.6 (22) | -100.0 (3) | -100.0 (7) | -100.0 (12) |
| +30 to +40 | Under | – | – | +90.9 (1) | – | – | – |
| +40 to +50 | Over | – | -100.0 (4) | +30.0 (6) | – | -100.0 (2) | -100.0 (3) |
| +50 to +60 | Over | -100.0 (1) | -100.0 (1) | -100.0 (3) | – | -100.0 (1) | -100.0 (1) |
| +60 and up | Over | +125.0 (4) | -100.0 (1) | +80.0 (5) | -100.0 (1) | -100.0 (1) | -100.0 (2) |

### points 2.5

| EV | Side | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| below −40 | Over | -45.0 (81) | -42.7 (76) | -37.3 (212) | -49.3 (85) | -44.2 (78) | -35.6 (223) |
| −40 to −30 | Over | -66.8 (44) | +47.3 (45) | +7.9 (132) | -66.9 (44) | +50.6 (44) | -3.3 (132) |
| −30 to −20 | Over | -25.1 (41) | -0.8 (27) | +8.8 (98) | -9.0 (41) | +3.0 (26) | +18.6 (95) |
| −20 to −10 | Over | -51.4 (36) | +81.7 (24) | -24.6 (81) | -68.8 (32) | +74.4 (25) | -20.7 (75) |
| −20 to −10 | Under | +14.3 (2) | – | +14.3 (2) | +12.0 (3) | – | +12.0 (3) |
| −10 to 0 | Over | +21.5 (16) | -100.0 (15) | -19.5 (44) | +14.4 (17) | -75.9 (16) | -26.0 (45) |
| −10 to 0 | Under | +0.7 (102) | +2.1 (60) | +0.2 (226) | 0.0 (107) | +1.7 (63) | -0.2 (234) |
| 0 to +10 | Over | +42.9 (7) | -57.5 (10) | -38.0 (23) | +66.7 (6) | -100.0 (8) | -52.4 (21) |
| 0 to +10 | Under | +2.1 (132) | -0.7 (150) | -0.6 (392) | +1.7 (124) | -0.9 (147) | -0.8 (381) |
| +10 to +20 | Over | -100.0 (6) | -100.0 (7) | -61.5 (20) | -100.0 (6) | -100.0 (7) | -59.5 (19) |
| +10 to +20 | Under | +37.0 (1) | +25.0 (1) | +28.4 (4) | +37.0 (1) | +25.0 (1) | +28.4 (4) |
| +20 to +30 | Over | -100.0 (2) | -100.0 (5) | -100.0 (7) | -100.0 (3) | -100.0 (5) | -100.0 (8) |
| +30 to +40 | Over | -100.0 (2) | -100.0 (1) | -100.0 (4) | -100.0 (1) | -100.0 (1) | -100.0 (3) |
| +50 to +60 | Over | -100.0 (2) | -100.0 (1) | -100.0 (3) | -100.0 (2) | -100.0 (1) | -100.0 (3) |

### sog 1.5

| EV | Side | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| below −40 | Over | – | -100.0 (1) | -47.5 (4) | – | – | -100.0 (2) |
| below −40 | Under | – | – | +22.5 (2) | -41.7 (23) | -100.0 (4) | -53.3 (51) |
| −40 to −30 | Over | -100.0 (4) | +42.6 (8) | -30.1 (25) | -100.0 (1) | +41.6 (5) | -29.4 (16) |
| −40 to −30 | Under | -53.6 (5) | -100.0 (1) | -30.9 (20) | -12.7 (17) | -73.3 (15) | -40.2 (57) |
| −30 to −20 | Over | -18.8 (23) | -63.8 (23) | -37.8 (84) | -37.1 (22) | -57.9 (18) | -45.3 (77) |
| −30 to −20 | Under | +13.1 (33) | -55.4 (26) | -16.6 (117) | -13.3 (43) | -28.2 (37) | -15.9 (171) |
| −20 to −10 | Over | 0.0 (51) | -1.3 (71) | +0.4 (266) | +0.7 (61) | +0.8 (64) | +1.9 (266) |
| −20 to −10 | Under | -8.5 (118) | -22.7 (97) | -5.3 (440) | -2.8 (139) | -1.4 (94) | -3.9 (499) |
| −10 to 0 | Over | +1.8 (177) | -7.8 (149) | +2.8 (683) | -4.8 (185) | -8.7 (164) | -1.0 (737) |
| −10 to 0 | Under | -7.2 (195) | +5.4 (171) | -4.6 (748) | -7.1 (172) | -7.3 (172) | -6.5 (711) |
| 0 to +10 | Over | +4.3 (218) | +2.0 (193) | +3.4 (831) | +3.3 (197) | +4.5 (176) | +4.4 (765) |
| 0 to +10 | Under | -6.0 (135) | +5.4 (130) | -1.9 (548) | -5.9 (97) | +10.4 (103) | -7.9 (423) |
| +10 to +20 | Over | -1.1 (69) | +14.7 (55) | +0.8 (275) | +2.3 (51) | +10.2 (45) | -1.0 (222) |
| +10 to +20 | Under | +18.8 (51) | +11.1 (58) | +4.9 (249) | +6.4 (28) | +12.2 (39) | +12.8 (150) |
| +20 to +30 | Over | +24.0 (10) | +61.3 (5) | -15.7 (34) | +29.6 (8) | +50.6 (4) | -12.4 (31) |
| +20 to +30 | Under | -4.7 (15) | +39.3 (17) | +26.3 (70) | -45.9 (7) | +41.4 (7) | +33.8 (30) |
| +30 to +40 | Over | -100.0 (1) | – | 0.0 (5) | -100.0 (1) | – | -23.3 (3) |
| +30 to +40 | Under | +105.0 (1) | +41.4 (5) | +35.7 (11) | – | +24.2 (4) | +43.8 (5) |
| +40 to +50 | Under | – | +110.0 (1) | +110.0 (1) | – | – | – |
| +50 to +60 | Under | – | – | +120.0 (1) | – | – | +104.0 (1) |
| +60 and up | Over | – | +290.0 (1) | +290.0 (1) | – | – | – |
| +60 and up | Under | – | – | +117.0 (1) | – | – | – |

### sog 2.5

| EV | Side | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| below −40 | Over | -100.0 (3) | +120.0 (1) | -31.2 (8) | -100.0 (3) | +120.0 (1) | -39.7 (9) |
| below −40 | Under | – | – | – | -100.0 (1) | – | -82.8 (6) |
| −40 to −30 | Over | -100.0 (2) | -27.0 (7) | -25.6 (30) | -100.0 (4) | -43.2 (9) | -25.3 (35) |
| −40 to −30 | Under | – | – | – | -8.9 (7) | – | -33.5 (32) |
| −30 to −20 | Over | +0.7 (15) | -34.5 (11) | +11.1 (75) | +27.1 (22) | -7.4 (10) | +10.6 (91) |
| −30 to −20 | Under | -23.3 (3) | -55.0 (4) | -32.5 (11) | -11.6 (20) | -54.0 (7) | -24.4 (53) |
| −20 to −10 | Over | -12.4 (67) | -3.1 (40) | -8.6 (230) | -31.6 (74) | -21.4 (53) | -10.2 (269) |
| −20 to −10 | Under | +8.7 (52) | +33.4 (23) | +0.6 (187) | -4.5 (81) | +18.9 (40) | -1.1 (266) |
| −10 to 0 | Over | -13.9 (117) | -8.0 (121) | -1.4 (491) | -9.9 (123) | -5.7 (117) | -4.9 (505) |
| −10 to 0 | Under | +2.8 (172) | +3.4 (122) | +1.4 (617) | +6.0 (165) | +0.5 (134) | -0.3 (612) |
| 0 to +10 | Over | -11.9 (110) | -28.4 (88) | -11.8 (430) | -15.5 (109) | -23.6 (84) | -11.4 (406) |
| 0 to +10 | Under | +8.9 (115) | +15.7 (118) | +4.1 (503) | +6.1 (78) | +19.7 (94) | +4.0 (372) |
| +10 to +20 | Over | -9.9 (58) | +36.1 (27) | -1.2 (169) | +2.2 (41) | +36.7 (23) | -1.9 (136) |
| +10 to +20 | Under | +23.8 (35) | -11.4 (28) | +6.3 (144) | +11.5 (25) | -22.7 (24) | -6.6 (103) |
| +20 to +30 | Over | +58.3 (10) | +3.5 (8) | +9.9 (47) | +68.2 (6) | -10.7 (6) | -0.7 (32) |
| +20 to +30 | Under | +17.7 (6) | +9.0 (8) | +4.9 (27) | +9.4 (3) | +22.8 (4) | +14.9 (10) |
| +30 to +40 | Over | +260.0 (1) | +117.0 (1) | +34.5 (11) | +260.0 (1) | +117.0 (1) | +146.7 (6) |
| +30 to +40 | Under | – | – | -100.0 (2) | – | -100.0 (1) | -100.0 (2) |
| +40 to +50 | Under | – | -100.0 (1) | -100.0 (1) | – | – | – |
| +50 to +60 | Over | – | – | -100.0 (1) | – | – | -100.0 (1) |

### sog 3.5

| EV | Side | All last week | All current week | All past 4 weeks | Four last week | Four current week | Four past 4 weeks |
|---|---|---:|---:|---:|---:|---:|---:|
| below −40 | Over | – | – | +25.0 (4) | – | – | -16.7 (6) |
| −40 to −30 | Over | -100.0 (3) | -100.0 (1) | +55.0 (21) | -100.0 (8) | -100.0 (1) | +14.8 (32) |
| −40 to −30 | Under | – | – | – | – | – | +3.1 (1) |
| −30 to −20 | Over | -35.9 (15) | +13.1 (7) | -37.5 (61) | -24.1 (24) | -5.2 (8) | -41.1 (77) |
| −30 to −20 | Under | – | – | – | +20.2 (2) | – | -7.2 (5) |
| −20 to −10 | Over | -61.2 (32) | -35.7 (11) | -27.6 (122) | -3.9 (29) | -20.4 (14) | -8.6 (124) |
| −20 to −10 | Under | +33.9 (9) | – | +8.9 (26) | -8.5 (31) | – | -6.8 (87) |
| −10 to 0 | Over | +49.8 (31) | -19.6 (22) | +12.5 (144) | +30.1 (26) | -30.6 (22) | +15.3 (143) |
| −10 to 0 | Under | +3.1 (59) | -12.6 (18) | -6.2 (263) | +13.7 (42) | -14.3 (25) | -4.8 (233) |
| 0 to +10 | Over | +25.4 (21) | +19.3 (12) | +12.2 (101) | -53.9 (21) | +70.1 (9) | -10.2 (95) |
| 0 to +10 | Under | -1.2 (32) | +7.5 (25) | +2.5 (158) | -5.3 (26) | +9.7 (21) | -4.0 (126) |
| +10 to +20 | Over | -79.4 (12) | +190.5 (2) | -13.3 (38) | -58.8 (6) | +156.0 (1) | -13.3 (25) |
| +10 to +20 | Under | +27.0 (18) | -12.0 (12) | +4.8 (60) | +34.3 (9) | -17.3 (9) | +5.5 (37) |
| +20 to +30 | Over | -100.0 (1) | – | +26.8 (14) | -100.0 (1) | – | -58.3 (6) |
| +20 to +30 | Under | +115.0 (1) | – | +72.4 (5) | – | – | +120.0 (1) |
| +30 to +40 | Over | – | – | -100.0 (3) | -100.0 (1) | – | -100.0 (1) |
| +30 to +40 | Under | – | – | +135.0 (1) | – | – | +135.0 (1) |
| +40 to +50 | Over | -100.0 (3) | – | -100.0 (3) | -100.0 (2) | – | -100.0 (2) |
| +50 to +60 | Over | – | – | +800.0 (1) | – | – | +800.0 (1) |
| +60 and up | Over | -100.0 (1) | – | -100.0 (1) | -100.0 (1) | – | -100.0 (1) |

