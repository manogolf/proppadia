# NHL plus-money price view (through 2026-12-05)

Rebuilt weekly with the model evaluation. The subject is the model's underdog side: every side of a graded production pick whose model fair odds are plus money (the model gives it under 50%), banded by those fair odds, as the 8rain fair-odds filter would show it at +100 or longer. Each side is settled at one unit at the best quoted price before the prediction, at the operator's books (BetOnline, Novig, Kalshi, Pinnacle) and across all books (members' view). Positive EV means the book's price is longer than the model's fair price. Every side and price is in `priced_rows.csv` under `artifacts/analysis/nhl/price_view/weekly_2026-12-05/`. Collection only: no filter is chosen from these tables until the readiness counts are met.

- Points: goals + assists model (`2f0824cf…`; production to 2026-12-06, then the MRL arm `d4b46203…` — the view's "current" days follow the production identity), 18 slates (2026-11-16 to 2026-12-05).
- SOG: `NHL_SOG_COUNT_HGB_V2`, 19 slates from 2026-11-15.

## Readiness

Positive-EV underdog sides at the operator's books; a market is ready for evaluation when every fair-odds band has 100.

| Market | Fair odds | Picks | Needed | Ready |
|---|---|---|---|---|
| sog | +100 to +129 | 347 | 100 | yes |
| sog | +130 to +169 | 242 | 100 | yes |
| sog | +170 to +249 | 217 | 100 | yes |
| sog | +250 or longer | 301 | 100 | yes |
| points | +100 to +129 | 337 | 100 | yes |
| points | +130 to +169 | 259 | 100 | yes |
| points | +170 to +249 | 112 | 100 | yes |
| points | +250 or longer | 295 | 100 | yes |
| sog over 1.5 | +100 to +109 | 51 | 100 | no |
| sog over 1.5 | +110 to +119 | 25 | 100 | no |
| sog over 1.5 | +120 to +129 | 10 | 100 | no |
| sog over 1.5 | +130 to +169 | 25 | 100 | no |
| sog over 1.5 | +170 to +249 | 1 | 100 | no |
| sog over 1.5 | +250 or longer | 0 | 100 | no |

## Underdog sides with positive EV — operator's books

By fair odds:

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 116 | 61-55 | 52.6 | 46.9 | +19.9% |
| points | OVER | +130 to +169 | 113 | 42-71 | 37.2 | 40.4 | -1.2% |
| points | OVER | +170 to +249 | 67 | 18-49 | 26.9 | 34.1 | -17.4% |
| points | OVER | +250 or longer | 286 | 30-256 | 10.5 | 15.0 | -23.3% |
| points | UNDER | +100 to +129 | 221 | 100-121 | 45.2 | 47.0 | +4.1% |
| points | UNDER | +130 to +169 | 146 | 62-84 | 42.5 | 40.6 | +11.4% |
| points | UNDER | +170 to +249 | 45 | 11-34 | 24.4 | 34.2 | -23.2% |
| points | UNDER | +250 or longer | 9 | 3-6 | 33.3 | 26.3 | +30.2% |
| sog | OVER | +100 to +129 | 217 | 95-122 | 43.8 | 47.0 | +0.3% |
| sog | OVER | +130 to +169 | 204 | 76-128 | 37.2 | 40.5 | -0.2% |
| sog | OVER | +170 to +249 | 205 | 54-151 | 26.3 | 33.2 | -12.9% |
| sog | OVER | +250 or longer | 296 | 46-250 | 15.5 | 19.0 | -1.2% |
| sog | UNDER | +100 to +129 | 130 | 53-77 | 40.8 | 47.2 | -9.1% |
| sog | UNDER | +130 to +169 | 38 | 16-22 | 42.1 | 41.3 | +7.2% |
| sog | UNDER | +170 to +249 | 12 | 3-9 | 25.0 | 33.5 | -24.7% |
| sog | UNDER | +250 or longer | 5 | 2-3 | 40.0 | 24.9 | +58.0% |

By line, side and fair odds:

| market | line | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|---|
| points | 0.5 | OVER | +100 to +129 | 111 | 61-50 | 54.9 | 46.9 | +25.3% |
| points | 0.5 | OVER | +130 to +169 | 101 | 37-64 | 36.6 | 40.6 | -4.0% |
| points | 0.5 | OVER | +170 to +249 | 40 | 10-30 | 25.0 | 34.8 | -25.1% |
| points | 0.5 | UNDER | +100 to +129 | 219 | 100-119 | 45.7 | 46.9 | +5.0% |
| points | 0.5 | UNDER | +130 to +169 | 146 | 62-84 | 42.5 | 40.6 | +11.4% |
| points | 0.5 | UNDER | +170 to +249 | 45 | 11-34 | 24.4 | 34.2 | -23.2% |
| points | 0.5 | UNDER | +250 or longer | 9 | 3-6 | 33.3 | 26.3 | +30.2% |
| points | 1.5 | OVER | +100 to +129 | 5 | 0-5 | 0.0 | 46.8 | -100.0% |
| points | 1.5 | OVER | +130 to +169 | 12 | 5-7 | 41.7 | 38.8 | +22.1% |
| points | 1.5 | OVER | +170 to +249 | 27 | 8-19 | 29.6 | 33.0 | -6.0% |
| points | 1.5 | OVER | +250 or longer | 215 | 27-188 | 12.6 | 16.6 | -15.4% |
| points | 1.5 | UNDER | +100 to +129 | 2 | 0-2 | 0.0 | 48.2 | -100.0% |
| points | 2.5 | OVER | +250 or longer | 71 | 3-68 | 4.2 | 10.3 | -46.9% |
| sog | 1.5 | OVER | +100 to +129 | 86 | 43-43 | 50.0 | 47.8 | +11.4% |
| sog | 1.5 | OVER | +130 to +169 | 25 | 12-13 | 48.0 | 41.5 | +18.9% |
| sog | 1.5 | OVER | +170 to +249 | 1 | 0-1 | 0.0 | 35.2 | -100.0% |
| sog | 1.5 | UNDER | +100 to +129 | 90 | 32-58 | 35.6 | 47.1 | -19.7% |
| sog | 1.5 | UNDER | +130 to +169 | 30 | 12-18 | 40.0 | 41.5 | +0.2% |
| sog | 1.5 | UNDER | +170 to +249 | 9 | 2-7 | 22.2 | 33.4 | -36.0% |
| sog | 1.5 | UNDER | +250 or longer | 5 | 2-3 | 40.0 | 24.9 | +58.0% |
| sog | 2.5 | OVER | +100 to +129 | 111 | 43-68 | 38.7 | 46.5 | -8.9% |
| sog | 2.5 | OVER | +130 to +169 | 149 | 53-96 | 35.6 | 40.5 | -3.5% |
| sog | 2.5 | OVER | +170 to +249 | 168 | 44-124 | 26.2 | 33.3 | -13.9% |
| sog | 2.5 | OVER | +250 or longer | 68 | 13-55 | 19.1 | 25.8 | -23.7% |
| sog | 2.5 | UNDER | +100 to +129 | 35 | 20-15 | 57.1 | 47.6 | +24.8% |
| sog | 2.5 | UNDER | +130 to +169 | 8 | 4-4 | 50.0 | 40.5 | +33.4% |
| sog | 2.5 | UNDER | +170 to +249 | 3 | 1-2 | 33.3 | 33.8 | +9.3% |
| sog | 3.5 | OVER | +100 to +129 | 20 | 9-11 | 45.0 | 46.3 | +3.2% |
| sog | 3.5 | OVER | +130 to +169 | 30 | 11-19 | 36.7 | 40.2 | +0.0% |
| sog | 3.5 | OVER | +170 to +249 | 36 | 10-26 | 27.8 | 32.6 | -5.8% |
| sog | 3.5 | OVER | +250 or longer | 228 | 33-195 | 14.5 | 17.0 | +5.5% |
| sog | 3.5 | UNDER | +100 to +129 | 5 | 1-4 | 20.0 | 47.2 | -54.6% |

## Underdog sides with positive EV — all books

By fair odds:

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 126 | 64-62 | 50.8 | 46.9 | +16.2% |
| points | OVER | +130 to +169 | 160 | 58-102 | 36.2 | 40.0 | -1.4% |
| points | OVER | +170 to +249 | 213 | 65-148 | 30.5 | 33.3 | -1.5% |
| points | OVER | +250 or longer | 432 | 53-379 | 12.3 | 14.6 | -14.5% |
| points | UNDER | +100 to +129 | 235 | 105-130 | 44.7 | 46.9 | +3.3% |
| points | UNDER | +130 to +169 | 156 | 63-93 | 40.4 | 40.6 | +7.2% |
| points | UNDER | +170 to +249 | 54 | 15-39 | 27.8 | 34.0 | -10.7% |
| points | UNDER | +250 or longer | 13 | 3-10 | 23.1 | 26.8 | -9.8% |
| sog | OVER | +100 to +129 | 249 | 107-142 | 43.0 | 47.0 | -0.4% |
| sog | OVER | +130 to +169 | 243 | 81-162 | 33.3 | 40.5 | -9.3% |
| sog | OVER | +170 to +249 | 295 | 83-212 | 28.1 | 33.0 | -5.5% |
| sog | OVER | +250 or longer | 542 | 91-451 | 16.8 | 19.2 | +1.6% |
| sog | UNDER | +100 to +129 | 185 | 82-103 | 44.3 | 47.1 | -0.1% |
| sog | UNDER | +130 to +169 | 90 | 37-53 | 41.1 | 40.9 | +6.4% |
| sog | UNDER | +170 to +249 | 49 | 15-34 | 30.6 | 34.2 | -5.3% |
| sog | UNDER | +250 or longer | 12 | 3-9 | 25.0 | 26.4 | -3.3% |

By line, side and fair odds:

| market | line | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|---|
| points | 0.5 | OVER | +100 to +129 | 121 | 64-57 | 52.9 | 46.9 | +21.1% |
| points | 0.5 | OVER | +130 to +169 | 148 | 53-95 | 35.8 | 40.1 | -3.3% |
| points | 0.5 | OVER | +170 to +249 | 180 | 55-125 | 30.6 | 33.4 | -1.7% |
| points | 0.5 | OVER | +250 or longer | 14 | 3-11 | 21.4 | 27.6 | -21.1% |
| points | 0.5 | UNDER | +100 to +129 | 233 | 105-128 | 45.1 | 46.9 | +4.2% |
| points | 0.5 | UNDER | +130 to +169 | 156 | 63-93 | 40.4 | 40.6 | +7.2% |
| points | 0.5 | UNDER | +170 to +249 | 54 | 15-39 | 27.8 | 34.0 | -10.7% |
| points | 0.5 | UNDER | +250 or longer | 13 | 3-10 | 23.1 | 26.8 | -9.8% |
| points | 1.5 | OVER | +100 to +129 | 5 | 0-5 | 0.0 | 46.8 | -100.0% |
| points | 1.5 | OVER | +130 to +169 | 12 | 5-7 | 41.7 | 38.8 | +22.2% |
| points | 1.5 | OVER | +170 to +249 | 33 | 10-23 | 30.3 | 32.8 | -0.9% |
| points | 1.5 | OVER | +250 or longer | 308 | 46-262 | 14.9 | 16.2 | +2.8% |
| points | 1.5 | UNDER | +100 to +129 | 2 | 0-2 | 0.0 | 48.2 | -100.0% |
| points | 2.5 | OVER | +250 or longer | 110 | 4-106 | 3.6 | 8.8 | -61.9% |
| sog | 1.5 | OVER | +100 to +129 | 111 | 52-59 | 46.9 | 47.7 | +6.4% |
| sog | 1.5 | OVER | +130 to +169 | 38 | 15-23 | 39.5 | 41.5 | +0.1% |
| sog | 1.5 | OVER | +170 to +249 | 4 | 1-3 | 25.0 | 34.9 | -21.2% |
| sog | 1.5 | OVER | +250 or longer | 1 | 1-0 | 100.0 | 22.9 | +450.0% |
| sog | 1.5 | UNDER | +100 to +129 | 135 | 58-77 | 43.0 | 47.0 | -2.8% |
| sog | 1.5 | UNDER | +130 to +169 | 78 | 31-47 | 39.7 | 40.9 | +2.8% |
| sog | 1.5 | UNDER | +170 to +249 | 41 | 11-30 | 26.8 | 34.1 | -18.8% |
| sog | 1.5 | UNDER | +250 or longer | 11 | 3-8 | 27.3 | 26.3 | +5.5% |
| sog | 2.5 | OVER | +100 to +129 | 117 | 45-72 | 38.5 | 46.5 | -8.5% |
| sog | 2.5 | OVER | +130 to +169 | 170 | 55-115 | 32.4 | 40.4 | -10.8% |
| sog | 2.5 | OVER | +170 to +249 | 237 | 69-168 | 29.1 | 33.1 | -3.0% |
| sog | 2.5 | OVER | +250 or longer | 138 | 29-109 | 21.0 | 25.0 | -13.7% |
| sog | 2.5 | UNDER | +100 to +129 | 43 | 22-21 | 51.2 | 47.2 | +14.2% |
| sog | 2.5 | UNDER | +130 to +169 | 12 | 6-6 | 50.0 | 40.6 | +30.2% |
| sog | 2.5 | UNDER | +170 to +249 | 8 | 4-4 | 50.0 | 34.7 | +63.7% |
| sog | 2.5 | UNDER | +250 or longer | 1 | 0-1 | 0.0 | 28.1 | -100.0% |
| sog | 3.5 | OVER | +100 to +129 | 21 | 10-11 | 47.6 | 46.3 | +8.7% |
| sog | 3.5 | OVER | +130 to +169 | 35 | 11-24 | 31.4 | 39.9 | -12.1% |
| sog | 3.5 | OVER | +170 to +249 | 54 | 13-41 | 24.1 | 32.3 | -15.3% |
| sog | 3.5 | OVER | +250 or longer | 403 | 61-342 | 15.1 | 17.3 | +5.7% |
| sog | 3.5 | UNDER | +100 to +129 | 7 | 2-5 | 28.6 | 47.6 | -36.9% |

## SOG Over 1.5: model-underdog sides by fair odds

The same sides for this one line, tracked on their own (readiness above).

Positive EV, operator's books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 51 | 19-32 | 37.2 | 49.0 | -19.6% |
| +110 to +119 | 25 | 18-7 | 72.0 | 46.7 | +63.0% |
| +120 to +129 | 10 | 6-4 | 60.0 | 45.1 | +40.5% |
| +130 to +169 | 25 | 12-13 | 48.0 | 41.5 | +18.9% |
| +170 to +249 | 1 | 0-1 | 0.0 | 35.2 | -100.0% |

Positive EV, all books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 63 | 21-42 | 33.3 | 49.0 | -27.8% |
| +110 to +119 | 32 | 22-10 | 68.8 | 46.6 | +55.5% |
| +120 to +129 | 16 | 9-7 | 56.2 | 44.7 | +42.7% |
| +130 to +169 | 38 | 15-23 | 39.5 | 41.5 | +0.1% |
| +170 to +249 | 4 | 1-3 | 25.0 | 34.9 | -21.2% |
| +250 or longer | 1 | 1-0 | 100.0 | 22.9 | +450.0% |

Any EV, operator's books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 121 | 57-64 | 47.1 | 48.9 | -7.8% |
| +110 to +119 | 102 | 56-46 | 54.9 | 46.6 | +12.9% |
| +120 to +129 | 80 | 37-43 | 46.2 | 44.7 | -3.5% |
| +130 to +169 | 165 | 77-88 | 46.7 | 40.7 | +5.3% |
| +170 to +249 | 93 | 34-59 | 36.6 | 34.2 | -15.1% |
| +250 or longer | 13 | 4-9 | 30.8 | 25.2 | -22.4% |

## Every underdog side, any EV — operator's books

Context: the same sides without the positive-EV condition.

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 425 | 209-216 | 49.2 | 46.7 | -0.3% |
| points | OVER | +130 to +169 | 513 | 226-287 | 44.0 | 40.3 | -0.7% |
| points | OVER | +170 to +249 | 560 | 223-337 | 39.8 | 33.4 | +2.7% |
| points | OVER | +250 or longer | 4593 | 453-4140 | 9.9 | 8.5 | -30.6% |
| points | UNDER | +100 to +129 | 424 | 188-236 | 44.3 | 46.8 | -4.5% |
| points | UNDER | +130 to +169 | 297 | 129-168 | 43.4 | 40.6 | +4.5% |
| points | UNDER | +170 to +249 | 130 | 39-91 | 30.0 | 33.4 | -14.3% |
| points | UNDER | +250 or longer | 48 | 11-37 | 22.9 | 24.9 | -20.3% |
| sog | OVER | +100 to +129 | 533 | 246-287 | 46.2 | 46.7 | -3.6% |
| sog | OVER | +130 to +169 | 561 | 219-342 | 39.0 | 40.3 | -6.2% |
| sog | OVER | +170 to +249 | 760 | 249-511 | 32.8 | 33.0 | -8.3% |
| sog | OVER | +250 or longer | 2827 | 497-2330 | 17.6 | 15.9 | -13.6% |
| sog | UNDER | +100 to +129 | 479 | 237-242 | 49.5 | 46.9 | -0.9% |
| sog | UNDER | +130 to +169 | 496 | 225-271 | 45.4 | 40.3 | -3.0% |
| sog | UNDER | +170 to +249 | 525 | 173-352 | 33.0 | 33.4 | -33.0% |
| sog | UNDER | +250 or longer | 388 | 107-281 | 27.6 | 21.4 | -35.6% |

Return is profit per unit at the stated price; Model % is the model's mean probability for the side. Small cells move by chance: about +/-10 points of return at 100 picks.
