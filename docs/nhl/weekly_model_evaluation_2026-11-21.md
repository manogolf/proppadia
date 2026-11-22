# NHL weekly model evaluation — week ending 2026-11-21

Schedule: automatic weekly build is on; next report due 2026-11-29 (week ending 2026-11-28).

Week: 2026-11-15 to 2026-11-21 (6 slates with production rows). W-L table season to date: SOG (production and shadows) from 2026-10-08, Points HGB as production from 2026-10-10, Moneyline, Puck Line and Saves from 2026-10-01. Every other table covers the current production model only: SOG HGB from 2026-11-15, Points (current model identity) from 2026-11-16; retired models appear only in the gap table, labelled. Governed grades only. Two-sided lines from 2026-10-10: only picks whose exact line had the same book or prediction market quoting both Over and Under before the prediction (`backend/nhl/two_sided_lines.py`).

## Where every model stands (W-L)

| Lane | Model | Week | Win % | Season | Win % |
|---|---|---:|---:|---:|---:|
| moneyline | NHL_MONEYLINE_SHOT_FINISHING_CHALLENGER_V3 | 25-22 | 53.2% | 212-136 | 60.9% |
| moneyline | NHL_MONEYLINE_TEAM_SCHEDULE_LOGIT_CONTROL_V2 | 23-24 | 48.9% | 204-144 | 58.6% |
| points | production: HGB | 4301-748 | 85.2% | 27534-4656 | 85.5% |
| points | shadow: Phoenix (same players) | 2347-2702 | 46.5% | 13839-17166 | 44.6% |
| puck_line | NHL_PUCK_LINE_SHOT_PRIOR_CHALLENGER_V2 | 20-27 | 42.6% | 144-204 | 41.4% |
| puck_line | NHL_STANDARD_PUCK_LINE_SIMPLE_BASELINE_V1 | 20-27 | 42.6% | 147-201 | 42.2% |
| saves | production | 862-360 | 70.5% | 6226-2809 | 68.9% |
| sog | production | 3995-1054 | 79.1% | 26669-7237 | 78.7% |
| sog | shadow: A_PRIOR_SEASON_CARRY_FORWARD | 553-143 | 79.5% | 21540-6003 | 78.2% |
| sog | shadow: B_PRIOR_SEASON_RECENCY_WEIGHTED | 552-144 | 79.3% | 21376-6167 | 77.6% |
| sog | shadow: C_MULTISEASON_SHRUNK_PLAYER | 551-145 | 79.2% | 21605-5938 | 78.4% |
| sog | shadow: D_PLAYER_ROLE_HIERARCHICAL | 594-162 | 78.6% | 23055-6429 | 78.2% |
| sog | shadow: F_CURRENT_PRESEASON_UPDATE | 571-158 | 78.3% | 21917-6649 | 76.7% |
| sog | shadow: G_COLD_START_TO_CURRENT_SEASON_BLEND | 605-151 | 80.0% | 23142-6342 | 78.5% |
| sog | shadow: Poisson formula (latest pregame) | 595-161 | 78.7% | 12589-3503 | 78.2% |
| sog | shadow: SHRUNK_180 (latest pregame) | 611-145 | 80.8% | 12769-3323 | 79.3% |

## Probability quality (production SOG and Points HGB)

Brier and log loss on P(over); lower is better. Mean pick probability vs actual win rate shows calibration.

| Lane | Window | n | W-L | Win % | Mean pick prob | Brier | Log loss |
|---|---|---:|---:|---:|---:|---:|---:|
| sog | week | 5049 | 3995-1054 | 79.1% | 79.8% | 0.1439 | 0.4428 |
| sog | season | 5049 | 3995-1054 | 79.1% | 79.8% | 0.1439 | 0.4428 |
| points | week | 4509 | 3831-678 | 85.0% | 86.3% | 0.1065 | 0.3359 |
| points | season | 4509 | 3831-678 | 85.0% | 86.3% | 0.1065 | 0.3359 |

## Two-sided lines (production SOG and Points HGB)

The same measures on picks whose line had a two-sided quote: the level where the model meets the market. Share = two-sided picks out of all settled picks on slates with quote evidence.

| Lane | Window | n | Share | W-L | Win % | Mean pick prob | Brier | Log loss |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sog | week | 325 | 43.0% | 227-98 | 69.8% | 69.0% | 0.2044 | 0.5994 |
| sog | season | 325 | 43.0% | 227-98 | 69.8% | 69.0% | 0.2044 | 0.5994 |
| points | week | 2040 | 45.2% | 1507-533 | 73.9% | 76.4% | 0.1761 | 0.5280 |
| points | season | 2040 | 45.2% | 1507-533 | 73.9% | 76.4% | 0.1761 | 0.5280 |

## By line and side (week / season)

| Lane | Line | Side | Week W-L | Week two-sided | Season W-L | Season win % | Season two-sided | Two-sided win % |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| points | 0.5 | OVER | 168-95 | 165-91 | 168-95 | 63.9% | 165-91 | 64.5% |
| points | 0.5 | UNDER | 853-387 | 449-283 | 853-387 | 68.8% | 449-283 | 61.3% |
| points | 1.5 | OVER | 1-0 | 1-0 | 1-0 | 100.0% | 1-0 | 100.0% |
| points | 1.5 | UNDER | 1349-153 | 653-133 | 1349-153 | 89.8% | 653-133 | 83.1% |
| points | 2.5 | UNDER | 1460-43 | 239-26 | 1460-43 | 97.1% | 239-26 | 90.2% |
| sog | 1.5 | OVER | 364-218 | 58-26 | 364-218 | 62.5% | 58-26 | 69.0% |
| sog | 1.5 | UNDER | 759-342 | 31-18 | 759-342 | 68.9% | 31-18 | 63.3% |
| sog | 2.5 | OVER | 56-42 | 10-1 | 56-42 | 57.1% | 10-1 | 90.9% |
| sog | 2.5 | UNDER | 1289-296 | 70-35 | 1289-296 | 81.3% | 70-35 | 66.7% |
| sog | 3.5 | OVER | 4-3 | 2-0 | 4-3 | 57.1% | 2-0 | 100.0% |
| sog | 3.5 | UNDER | 1523-153 | 56-18 | 1523-153 | 90.9% | 56-18 | 75.7% |

## Model vs market by gap (two-sided lines, season to date)

Gap = model probability on its side minus the market's no-vig probability on that side (median across books). Lower log loss is better; the closer of the two shows who forecast better. `sog formula` is the Poisson formula: production until 2026-10-25, the `sog_poisson_formula_shadow` lane after (latest pregame capture per player-game). `points retired models` is production Points before the current model; for history only.

| Lane | Gap | Side | Week W-L | Season W-L | Win % | Model | Market | Log loss model | Log loss market |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| points | model 10+ below | OVER | 2-1 | 2-1 | 66.7% | 56.6% | 68.9% | 0.6329 | 0.6225 |
| points | model 10+ below | UNDER | 2-0 | 2-0 | 100.0% | 58.4% | 69.5% | 0.5386 | 0.3640 |
| points | within 10 | OVER | 164-89 | 164-89 | 64.8% | 58.5% | 58.3% | 0.6508 | 0.6542 |
| points | within 10 | UNDER | 1285-403 | 1285-403 | 76.1% | 79.2% | 76.1% | 0.4990 | 0.4900 |
| points | 10-15 above | OVER | 0-1 | 0-1 | 0.0% | 60.2% | 46.3% | 0.9204 | 0.6222 |
| points | 10-15 above | UNDER | 46-31 | 46-31 | 59.7% | 75.1% | 63.3% | 0.6829 | 0.6262 |
| points | over 15 above | UNDER | 8-8 | 8-8 | 50.0% | 75.3% | 57.6% | 0.8471 | 0.6856 |
| points retired models | model 10+ below | OVER | 0-0 | 28-6 | 82.4% | 55.4% | 69.7% | 0.6178 | 0.5029 |
| points retired models | model 10+ below | UNDER | 0-0 | 49-19 | 72.1% | 58.4% | 71.0% | 0.6447 | 0.6103 |
| points retired models | within 10 | OVER | 24-7 | 725-446 | 61.9% | 58.8% | 58.6% | 0.6583 | 0.6502 |
| points retired models | within 10 | UNDER | 162-45 | 6316-1713 | 78.7% | 79.9% | 76.9% | 0.4685 | 0.4635 |
| points retired models | 10-15 above | OVER | 0-0 | 27-17 | 61.4% | 61.8% | 50.0% | 0.6356 | 0.6593 |
| points retired models | 10-15 above | UNDER | 11-5 | 571-276 | 67.4% | 79.8% | 67.7% | 0.6285 | 0.5733 |
| points retired models | over 15 above | OVER | 0-0 | 6-13 | 31.6% | 56.3% | 37.3% | 0.6961 | 0.5477 |
| points retired models | over 15 above | UNDER | 2-0 | 320-239 | 57.2% | 76.8% | 56.4% | 0.7643 | 0.6404 |
| sog | model 10+ below | UNDER | 1-0 | 1-0 | 100.0% | 64.7% | 76.3% | 0.4347 | 0.2703 |
| sog | within 10 | OVER | 60-24 | 60-24 | 71.4% | 60.8% | 58.9% | 0.6073 | 0.6071 |
| sog | within 10 | UNDER | 145-65 | 145-65 | 69.0% | 72.0% | 69.7% | 0.6026 | 0.5810 |
| sog | 10-15 above | OVER | 7-2 | 7-2 | 77.8% | 64.8% | 52.8% | 0.5187 | 0.6210 |
| sog | 10-15 above | UNDER | 10-6 | 10-6 | 62.5% | 73.2% | 61.5% | 0.6319 | 0.6184 |
| sog | over 15 above | OVER | 3-1 | 3-1 | 75.0% | 74.6% | 52.3% | 0.4224 | 0.6254 |
| sog | over 15 above | UNDER | 1-0 | 1-0 | 100.0% | 70.5% | 52.5% | 0.3501 | 0.6451 |
| sog formula | model 10+ below | OVER | 1-1 | 38-13 | 74.5% | 55.2% | 68.5% | 0.6546 | 0.5802 |
| sog formula | model 10+ below | UNDER | 13-1 | 208-58 | 78.2% | 60.6% | 74.9% | 0.5925 | 0.5292 |
| sog formula | within 10 | OVER | 41-19 | 919-645 | 58.8% | 61.4% | 58.6% | 0.6537 | 0.6491 |
| sog formula | within 10 | UNDER | 102-47 | 2268-938 | 70.7% | 69.7% | 67.9% | 0.5728 | 0.5653 |
| sog formula | 10-15 above | OVER | 13-13 | 319-267 | 54.4% | 66.6% | 54.2% | 0.6688 | 0.6381 |
| sog formula | 10-15 above | UNDER | 15-14 | 483-275 | 63.7% | 75.3% | 63.0% | 0.6683 | 0.6219 |
| sog formula | over 15 above | OVER | 11-7 | 283-264 | 51.7% | 71.0% | 50.4% | 0.7491 | 0.6655 |
| sog formula | over 15 above | UNDER | 14-13 | 490-288 | 63.0% | 78.0% | 56.8% | 0.7008 | 0.6382 |

## Your searches vs the market (current models, season to date)

The operator's 8rain searches applied to the current models' picks on two-sided lines, at the best price quoted before the prediction at BetOnline, Novig, Kalshi or Pinnacle. Market = the median no-vig probability on that side across books, as in the gap table. A search finds real edge only if its win rate beats the market, not just the model; the price has to beat the market too for a profit. Price beats market = share of plays whose price was better than market fair (NHL Backlog P2.55).

| Search | Plays | Per slate | Week W-L | Season W-L | Win % | Model | Market | Price | ROI | Price beats market |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Points Under 0.5 | 90 | 18.0 | 42-48 | 42-48 | 46.7% | 64.4% | 56.5% | 58.2% | -20.2% | 2.2% |
| Points Over 0.5 | 8 | 1.6 | 5-3 | 5-3 | 62.5% | 65.0% | 56.4% | 57.4% | +6.5% | 12.5% |
| SOG Over 1.5 | 8 | 4.0 | 5-3 | 5-3 | 62.5% | 66.4% | 56.7% | 57.9% | +4.8% | 25.0% |
| SOG Under 1.5 | 2 | 1.0 | 2-0 | 2-0 | 100.0% | 68.9% | 53.6% | 54.4% | +83.7% | 50.0% |

## Areas for improvement (season, segments with at least 40 picks)

Gap = actual win rate minus the model's average confidence in its pick. Negative means overconfident.

| Lane | Line | Side | Band | n | Win % | Predicted | Gap |
|---|---:|---|---|---:|---:|---:|---:|
| sog | 1.5 | OVER | .55-.60 | 115 | 53.0% | 57.6% | -4.6 pts |
| sog | 1.5 | OVER | .60-.70 | 203 | 61.6% | 64.7% | -3.2 pts |
| points | 0.5 | UNDER | .40-.45 | 126 | 54.8% | 57.9% | -3.1 pts |
| points | 0.5 | UNDER | .00-.30 | 696 | 76.0% | 78.8% | -2.8 pts |
| sog | 1.5 | UNDER | .45-.50 | 120 | 50.0% | 52.4% | -2.4 pts |
| sog | 1.5 | UNDER | .40-.45 | 116 | 55.2% | 57.5% | -2.3 pts |
| points | 0.5 | OVER | .55-.60 | 82 | 65.9% | 57.5% | +8.3 pts |
| points | 0.5 | OVER | .60-.70 | 66 | 72.7% | 64.1% | +8.6 pts |
| sog | 2.5 | UNDER | .40-.45 | 68 | 70.6% | 57.6% | +13.0 pts |

Two-sided lines only (at least 40 picks):

| Lane | Line | Side | Band | n | Win % | Predicted | Gap |
|---|---:|---|---|---:|---:|---:|---:|
| sog | 2.5 | UNDER | .30-.40 | 40 | 55.0% | 65.7% | -10.7 pts |
| points | 0.5 | UNDER | .00-.30 | 215 | 67.4% | 74.9% | -7.4 pts |
| points | 2.5 | UNDER | .00-.30 | 265 | 90.2% | 93.9% | -3.7 pts |
| sog | 3.5 | UNDER | .00-.30 | 65 | 80.0% | 83.7% | -3.7 pts |
| points | 1.5 | UNDER | .00-.30 | 755 | 84.4% | 87.8% | -3.4 pts |
| points | 0.5 | UNDER | .40-.45 | 121 | 54.5% | 57.8% | -3.3 pts |
| points | 0.5 | OVER | .50-.55 | 93 | 55.9% | 52.6% | +3.3 pts |
| points | 0.5 | OVER | .60-.70 | 66 | 72.7% | 64.1% | +8.6 pts |
| points | 0.5 | OVER | .55-.60 | 79 | 67.1% | 57.5% | +9.6 pts |

## Improvement log

New this week: IMP-039, IMP-040, IMP-041, IMP-042, IMP-043, IMP-044, IMP-045. Still flagged: none. Open or in test: 7. Full log: `docs/nhl/model_improvement_log.md`.

## Data health

Latest player performance pulse: `NHL PULSE 2026-11-21: PASS | 4 lanes verified | new transitions 32058 | invalid evidence 0 | invalid identities 0 | hash mismatches 0 | missing files 0`

## Not yet covered

- Closing-line value.
- Moneyline and Puck Line probability quality (W-L only above).
