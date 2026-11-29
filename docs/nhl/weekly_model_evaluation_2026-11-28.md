# NHL weekly model evaluation — week ending 2026-11-28

Schedule: automatic weekly build is on; next report due 2026-12-06 (week ending 2026-12-05).

Week: 2026-11-22 to 2026-11-28 (6 slates with production rows). W-L table season to date: SOG (production and shadows) from 2026-10-08, Points HGB as production from 2026-10-10, Moneyline, Puck Line and Saves from 2026-10-01. Every other table covers the current production model only: SOG HGB from 2026-11-15, Points (current model identity) from 2026-11-16; retired models appear only in the gap table, labelled. Governed grades only. Two-sided lines from 2026-10-10: only picks whose exact line had the same book or prediction market quoting both Over and Under before the prediction (`backend/nhl/two_sided_lines.py`).

## Where every model stands (W-L)

| Lane | Model | Week | Win % | Season | Win % |
|---|---|---:|---:|---:|---:|
| moneyline | NHL_MONEYLINE_SHOT_FINISHING_CHALLENGER_V3 | 27-28 | 49.1% | 239-164 | 59.3% |
| moneyline | NHL_MONEYLINE_TEAM_SCHEDULE_LOGIT_CONTROL_V2 | 29-26 | 52.7% | 233-170 | 57.8% |
| points | production: HGB | 5084-838 | 85.8% | 32618-5494 | 85.6% |
| points | shadow: Phoenix (same players) | 2646-3276 | 44.7% | 16485-20442 | 44.6% |
| puck_line | NHL_PUCK_LINE_SHOT_PRIOR_CHALLENGER_V2 | 20-35 | 36.4% | 164-239 | 40.7% |
| puck_line | NHL_STANDARD_PUCK_LINE_SIMPLE_BASELINE_V1 | 20-35 | 36.4% | 167-236 | 41.4% |
| saves | production | 988-429 | 69.7% | 7214-3238 | 69.0% |
| sog | production | 4668-1254 | 78.8% | 31337-8491 | 78.7% |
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
| sog | week | 5922 | 4668-1254 | 78.8% | 79.9% | 0.1469 | 0.4492 |
| sog | season | 10971 | 8663-2308 | 79.0% | 79.9% | 0.1455 | 0.4463 |
| points | week | 5922 | 5084-838 | 85.8% | 86.3% | 0.0980 | 0.3087 |
| points | season | 10431 | 8915-1516 | 85.5% | 86.3% | 0.1017 | 0.3205 |

## Two-sided lines (production SOG and Points HGB)

The same measures on picks whose line had a two-sided quote: the level where the model meets the market. Share = two-sided picks out of all settled picks on slates with quote evidence.

| Lane | Window | n | Share | W-L | Win % | Mean pick prob | Brier | Log loss |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sog | week | 1870 | 31.6% | 1220-650 | 65.2% | 66.5% | 0.2174 | 0.6247 |
| sog | season | 3678 | 33.5% | 2395-1283 | 65.1% | 66.6% | 0.2181 | 0.6271 |
| points | week | 2652 | 44.8% | 2003-649 | 75.5% | 76.2% | 0.1614 | 0.4882 |
| points | season | 4692 | 45.0% | 3510-1182 | 74.8% | 76.3% | 0.1678 | 0.5055 |

## By line and side (week / season)

| Lane | Line | Side | Week W-L | Week two-sided | Season W-L | Season win % | Season two-sided | Two-sided win % |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| points | 0.5 | OVER | 196-155 | 195-153 | 364-250 | 59.3% | 360-244 | 59.6% |
| points | 0.5 | UNDER | 1131-492 | 621-348 | 1984-879 | 69.3% | 1070-631 | 62.9% |
| points | 1.5 | OVER | 0-1 | 0-1 | 1-1 | 50.0% | 1-1 | 50.0% |
| points | 1.5 | UNDER | 1816-157 | 847-124 | 3165-310 | 91.1% | 1500-257 | 85.4% |
| points | 2.5 | UNDER | 1941-33 | 340-23 | 3401-76 | 97.8% | 579-49 | 92.2% |
| sog | 1.5 | OVER | 432-247 | 326-203 | 796-465 | 63.1% | 628-391 | 61.6% |
| sog | 1.5 | UNDER | 888-407 | 176-155 | 1647-749 | 68.7% | 366-298 | 55.1% |
| sog | 2.5 | OVER | 56-62 | 44-53 | 112-104 | 51.9% | 92-88 | 51.1% |
| sog | 2.5 | UNDER | 1510-346 | 371-154 | 2799-642 | 81.3% | 744-331 | 69.2% |
| sog | 3.5 | OVER | 1-6 | 1-5 | 5-9 | 35.7% | 5-8 | 38.5% |
| sog | 3.5 | UNDER | 1781-186 | 302-80 | 3304-339 | 90.7% | 560-167 | 77.0% |

## Model vs market by gap (two-sided lines, season to date)

Gap = model probability on its side minus the market's no-vig probability on that side (median across books). Lower log loss is better; the closer of the two shows who forecast better. `sog formula` is the Poisson formula: production until 2026-10-25, the `sog_poisson_formula_shadow` lane after (latest pregame capture per player-game). `points retired models` is production Points before the current model; for history only.

| Lane | Gap | Side | Week W-L | Season W-L | Win % | Model | Market | Log loss model | Log loss market |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| points | model 10+ below | OVER | 0-1 | 2-2 | 50.0% | 56.1% | 68.0% | 0.6728 | 0.7336 |
| points | model 10+ below | UNDER | 4-2 | 6-2 | 75.0% | 59.8% | 71.7% | 0.6313 | 0.5796 |
| points | within 10 | OVER | 192-151 | 356-240 | 59.7% | 58.6% | 58.6% | 0.6694 | 0.6676 |
| points | within 10 | UNDER | 1724-447 | 3009-850 | 78.0% | 79.1% | 75.9% | 0.4702 | 0.4696 |
| points | 10-15 above | OVER | 1-2 | 1-3 | 25.0% | 66.2% | 54.1% | 0.7640 | 0.6035 |
| points | 10-15 above | UNDER | 67-40 | 113-71 | 61.4% | 75.2% | 63.6% | 0.6611 | 0.6169 |
| points | over 15 above | OVER | 2-0 | 2-0 | 100.0% | 59.5% | 40.7% | 0.5211 | 0.8994 |
| points | over 15 above | UNDER | 13-6 | 21-14 | 60.0% | 77.4% | 59.5% | 0.7063 | 0.6338 |
| points retired models | model 10+ below | OVER | 0-0 | 28-6 | 82.4% | 55.4% | 69.7% | 0.6178 | 0.5029 |
| points retired models | model 10+ below | UNDER | 0-0 | 49-19 | 72.1% | 58.4% | 71.0% | 0.6447 | 0.6103 |
| points retired models | within 10 | OVER | 0-0 | 725-446 | 61.9% | 58.8% | 58.6% | 0.6583 | 0.6502 |
| points retired models | within 10 | UNDER | 0-0 | 6316-1713 | 78.7% | 79.9% | 76.9% | 0.4685 | 0.4635 |
| points retired models | 10-15 above | OVER | 0-0 | 27-17 | 61.4% | 61.8% | 50.0% | 0.6356 | 0.6593 |
| points retired models | 10-15 above | UNDER | 0-0 | 571-276 | 67.4% | 79.8% | 67.7% | 0.6285 | 0.5733 |
| points retired models | over 15 above | OVER | 0-0 | 6-13 | 31.6% | 56.3% | 37.3% | 0.6961 | 0.5477 |
| points retired models | over 15 above | UNDER | 0-0 | 320-239 | 57.2% | 76.8% | 56.4% | 0.7643 | 0.6404 |
| sog | model 10+ below | OVER | 0-1 | 2-2 | 50.0% | 56.0% | 66.5% | 0.6399 | 0.6859 |
| sog | model 10+ below | UNDER | 3-1 | 4-1 | 80.0% | 59.6% | 71.3% | 0.5633 | 0.4699 |
| sog | within 10 | OVER | 356-251 | 685-468 | 59.4% | 62.2% | 59.8% | 0.6626 | 0.6548 |
| sog | within 10 | UNDER | 794-359 | 1553-726 | 68.1% | 68.5% | 66.4% | 0.6056 | 0.5987 |
| sog | 10-15 above | OVER | 14-8 | 34-14 | 70.8% | 69.4% | 57.7% | 0.6281 | 0.6586 |
| sog | 10-15 above | UNDER | 42-26 | 92-64 | 59.0% | 71.0% | 59.2% | 0.6960 | 0.6628 |
| sog | over 15 above | OVER | 1-1 | 4-3 | 57.1% | 70.5% | 50.5% | 0.5863 | 0.6260 |
| sog | over 15 above | UNDER | 10-3 | 21-5 | 80.8% | 73.0% | 55.5% | 0.5499 | 0.6579 |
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
| Points Under 0.5 | 196 | 17.8 | 62-44 | 104-92 | 53.1% | 64.4% | 56.5% | 58.0% | -8.5% | 2.6% |
| Points Over 0.5 | 23 | 2.1 | 6-9 | 11-12 | 47.8% | 66.6% | 57.4% | 58.6% | -19.0% | 8.7% |
| SOG Over 1.5 | 78 | 6.5 | 18-10 | 44-34 | 56.4% | 64.5% | 55.3% | 55.8% | +0.8% | 41.0% |
| SOG Under 1.5 | 16 | 1.3 | 3-3 | 11-5 | 68.8% | 65.7% | 51.2% | 53.2% | +29.1% | 6.2% |

## Areas for improvement (season, segments with at least 40 picks)

Gap = actual win rate minus the model's average confidence in its pick. Negative means overconfident.

| Lane | Line | Side | Band | n | Win % | Predicted | Gap |
|---|---:|---|---|---:|---:|---:|---:|
| points | 1.5 | UNDER | .30-.40 | 65 | 52.3% | 65.8% | -13.5 pts |
| sog | 2.5 | OVER | .50-.55 | 67 | 40.3% | 52.4% | -12.1 pts |
| sog | 2.5 | OVER | .60-.70 | 83 | 56.6% | 64.4% | -7.8 pts |
| points | 0.5 | OVER | .70-1.00 | 44 | 68.2% | 74.4% | -6.2 pts |
| sog | 1.5 | OVER | .70-1.00 | 339 | 73.5% | 78.0% | -4.5 pts |
| points | 0.5 | UNDER | .00-.30 | 1646 | 76.4% | 78.8% | -2.4 pts |
| points | 0.5 | OVER | .60-.70 | 157 | 67.5% | 64.1% | +3.5 pts |
| sog | 3.5 | UNDER | .30-.40 | 107 | 69.2% | 65.3% | +3.9 pts |
| sog | 2.5 | UNDER | .40-.45 | 148 | 68.9% | 57.5% | +11.4 pts |

Two-sided lines only (at least 40 picks):

| Lane | Line | Side | Band | n | Win % | Predicted | Gap |
|---|---:|---|---|---:|---:|---:|---:|
| points | 1.5 | UNDER | .30-.40 | 65 | 52.3% | 65.8% | -13.5 pts |
| sog | 2.5 | OVER | .50-.55 | 60 | 41.7% | 52.5% | -10.8 pts |
| sog | 2.5 | OVER | .60-.70 | 66 | 54.5% | 64.6% | -10.0 pts |
| points | 0.5 | OVER | .70-1.00 | 44 | 68.2% | 74.4% | -6.2 pts |
| sog | 1.5 | UNDER | .30-.40 | 232 | 59.1% | 64.2% | -5.1 pts |
| points | 0.5 | UNDER | .00-.30 | 548 | 70.1% | 74.9% | -4.9 pts |
| sog | 3.5 | UNDER | .30-.40 | 89 | 68.5% | 65.1% | +3.5 pts |
| sog | 2.5 | UNDER | .45-.50 | 96 | 57.3% | 52.7% | +4.6 pts |
| sog | 2.5 | UNDER | .40-.45 | 132 | 68.9% | 57.6% | +11.4 pts |

## Improvement log

New this week: IMP-052, IMP-053, IMP-054, IMP-055. Still flagged: IMP-046, IMP-047, IMP-048, IMP-049, IMP-041, IMP-050, IMP-051. Open or in test: 17. Full log: `docs/nhl/model_improvement_log.md`.

## Data health

Latest player performance pulse: `NHL PULSE 2026-11-28: PASS | 4 lanes verified | new transitions 38092 | invalid evidence 0 | invalid identities 0 | hash mismatches 0 | missing files 0`

## Not yet covered

- Closing-line value.
- Moneyline and Puck Line probability quality (W-L only above).
