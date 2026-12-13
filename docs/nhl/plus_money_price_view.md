# NHL plus-money price view (through 2026-12-12)

Rebuilt weekly with the model evaluation. The subject is the model's underdog side: every side of a graded production pick whose model fair odds are plus money (the model gives it under 50%), banded by those fair odds, as the 8rain fair-odds filter would show it at +100 or longer. Each side is settled at one unit at the best quoted price before the prediction, at the operator's books (BetOnline, Novig, Kalshi, Pinnacle) and across all books (members' view). Positive EV means the book's price is longer than the model's fair price. Every side and price is in `priced_rows.csv` under `artifacts/analysis/nhl/price_view/weekly_2026-12-12/`. Collection only: no filter is chosen from these tables until the readiness counts are met.

- Points: goals + assists model (`bd6ebcef…`), 3 slates (2026-12-10 to 2026-12-12).
- SOG: `NHL_SOG_COUNT_HGB_V2`, 26 slates from 2026-11-15.

## Readiness

Positive-EV underdog sides at the operator's books; a market is ready for evaluation when every fair-odds band has 100.

| Market | Fair odds | Picks | Needed | Ready |
|---|---|---|---|---|
| sog | +100 to +129 | 468 | 100 | yes |
| sog | +130 to +169 | 335 | 100 | yes |
| sog | +170 to +249 | 291 | 100 | yes |
| sog | +250 or longer | 385 | 100 | yes |
| points | +100 to +129 | 55 | 100 | no |
| points | +130 to +169 | 54 | 100 | no |
| points | +170 to +249 | 39 | 100 | no |
| points | +250 or longer | 40 | 100 | no |
| sog over 1.5 | +100 to +109 | 58 | 100 | no |
| sog over 1.5 | +110 to +119 | 31 | 100 | no |
| sog over 1.5 | +120 to +129 | 14 | 100 | no |
| sog over 1.5 | +130 to +169 | 29 | 100 | no |
| sog over 1.5 | +170 to +249 | 2 | 100 | no |
| sog over 1.5 | +250 or longer | 0 | 100 | no |

## Underdog sides with positive EV — operator's books

By fair odds:

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 23 | 10-13 | 43.5 | 46.4 | -3.6% |
| points | OVER | +130 to +169 | 33 | 12-21 | 36.4 | 40.4 | +0.1% |
| points | OVER | +170 to +249 | 27 | 10-17 | 37.0 | 33.7 | +19.9% |
| points | OVER | +250 or longer | 40 | 6-34 | 15.0 | 17.4 | -31.3% |
| points | UNDER | +100 to +129 | 32 | 13-19 | 40.6 | 47.2 | -8.2% |
| points | UNDER | +130 to +169 | 21 | 7-14 | 33.3 | 41.1 | -13.2% |
| points | UNDER | +170 to +249 | 12 | 5-7 | 41.7 | 34.7 | +24.4% |
| sog | OVER | +100 to +129 | 269 | 118-151 | 43.9 | 46.9 | +1.1% |
| sog | OVER | +130 to +169 | 263 | 93-170 | 35.4 | 40.6 | -5.6% |
| sog | OVER | +170 to +249 | 269 | 79-190 | 29.4 | 33.2 | -3.8% |
| sog | OVER | +250 or longer | 373 | 60-313 | 16.1 | 19.3 | -1.6% |
| sog | UNDER | +100 to +129 | 199 | 78-121 | 39.2 | 47.1 | -12.1% |
| sog | UNDER | +130 to +169 | 72 | 29-43 | 40.3 | 41.0 | +1.5% |
| sog | UNDER | +170 to +249 | 22 | 5-17 | 22.7 | 33.3 | -27.6% |
| sog | UNDER | +250 or longer | 12 | 3-9 | 25.0 | 24.5 | -2.1% |

By line, side and fair odds:

| market | line | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|---|
| points | 0.5 | OVER | +100 to +129 | 22 | 10-12 | 45.5 | 46.4 | +0.8% |
| points | 0.5 | OVER | +130 to +169 | 31 | 11-20 | 35.5 | 40.3 | -3.2% |
| points | 0.5 | OVER | +170 to +249 | 15 | 3-12 | 20.0 | 34.3 | -32.7% |
| points | 0.5 | UNDER | +100 to +129 | 32 | 13-19 | 40.6 | 47.2 | -8.2% |
| points | 0.5 | UNDER | +130 to +169 | 21 | 7-14 | 33.3 | 41.1 | -13.2% |
| points | 0.5 | UNDER | +170 to +249 | 12 | 5-7 | 41.7 | 34.7 | +24.4% |
| points | 1.5 | OVER | +100 to +129 | 1 | 0-1 | 0.0 | 46.3 | -100.0% |
| points | 1.5 | OVER | +130 to +169 | 2 | 1-1 | 50.0 | 41.8 | +51.5% |
| points | 1.5 | OVER | +170 to +249 | 12 | 7-5 | 58.3 | 33.1 | +85.6% |
| points | 1.5 | OVER | +250 or longer | 31 | 6-25 | 19.4 | 18.3 | -11.4% |
| points | 2.5 | OVER | +250 or longer | 9 | 0-9 | 0.0 | 14.0 | -100.0% |
| sog | 1.5 | OVER | +100 to +129 | 103 | 51-52 | 49.5 | 47.7 | +10.5% |
| sog | 1.5 | OVER | +130 to +169 | 29 | 13-16 | 44.8 | 41.5 | +11.0% |
| sog | 1.5 | OVER | +170 to +249 | 2 | 0-2 | 0.0 | 34.5 | -100.0% |
| sog | 1.5 | UNDER | +100 to +129 | 139 | 53-86 | 38.1 | 47.0 | -13.7% |
| sog | 1.5 | UNDER | +130 to +169 | 53 | 21-32 | 39.6 | 41.1 | -1.0% |
| sog | 1.5 | UNDER | +170 to +249 | 16 | 3-13 | 18.8 | 33.0 | -39.0% |
| sog | 1.5 | UNDER | +250 or longer | 12 | 3-9 | 25.0 | 24.5 | -2.1% |
| sog | 2.5 | OVER | +100 to +129 | 142 | 57-85 | 40.1 | 46.5 | -4.9% |
| sog | 2.5 | OVER | +130 to +169 | 200 | 69-131 | 34.5 | 40.5 | -7.0% |
| sog | 2.5 | OVER | +170 to +249 | 222 | 66-156 | 29.7 | 33.3 | -3.0% |
| sog | 2.5 | OVER | +250 or longer | 83 | 19-64 | 22.9 | 25.7 | -7.4% |
| sog | 2.5 | UNDER | +100 to +129 | 54 | 24-30 | 44.4 | 47.4 | -2.4% |
| sog | 2.5 | UNDER | +130 to +169 | 19 | 8-11 | 42.1 | 40.9 | +8.5% |
| sog | 2.5 | UNDER | +170 to +249 | 6 | 2-4 | 33.3 | 33.9 | +3.0% |
| sog | 3.5 | OVER | +100 to +129 | 24 | 10-14 | 41.7 | 46.3 | -3.6% |
| sog | 3.5 | OVER | +130 to +169 | 34 | 11-23 | 32.4 | 40.2 | -11.8% |
| sog | 3.5 | OVER | +170 to +249 | 45 | 13-32 | 28.9 | 32.3 | -3.3% |
| sog | 3.5 | OVER | +250 or longer | 290 | 41-249 | 14.1 | 17.5 | +0.1% |
| sog | 3.5 | UNDER | +100 to +129 | 6 | 1-5 | 16.7 | 47.0 | -62.2% |

## Underdog sides with positive EV — all books

By fair odds:

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 26 | 11-15 | 42.3 | 46.5 | -6.1% |
| points | OVER | +130 to +169 | 45 | 13-32 | 28.9 | 40.1 | -19.8% |
| points | OVER | +170 to +249 | 47 | 15-32 | 31.9 | 33.4 | +3.3% |
| points | OVER | +250 or longer | 68 | 11-57 | 16.2 | 15.9 | -8.5% |
| points | UNDER | +100 to +129 | 34 | 13-21 | 38.2 | 47.2 | -12.5% |
| points | UNDER | +130 to +169 | 21 | 7-14 | 33.3 | 41.1 | -12.9% |
| points | UNDER | +170 to +249 | 14 | 6-8 | 42.9 | 34.6 | +30.1% |
| sog | OVER | +100 to +129 | 318 | 138-180 | 43.4 | 46.9 | +0.8% |
| sog | OVER | +130 to +169 | 308 | 100-208 | 32.5 | 40.5 | -12.3% |
| sog | OVER | +170 to +249 | 380 | 115-265 | 30.3 | 33.0 | +1.0% |
| sog | OVER | +250 or longer | 684 | 118-566 | 17.2 | 19.3 | +2.0% |
| sog | UNDER | +100 to +129 | 273 | 115-158 | 42.1 | 47.0 | -4.4% |
| sog | UNDER | +130 to +169 | 131 | 52-79 | 39.7 | 40.9 | +1.5% |
| sog | UNDER | +170 to +249 | 59 | 17-42 | 28.8 | 34.0 | -9.6% |
| sog | UNDER | +250 or longer | 19 | 4-15 | 21.1 | 25.6 | -18.7% |

By line, side and fair odds:

| market | line | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|---|
| points | 0.5 | OVER | +100 to +129 | 24 | 10-14 | 41.7 | 46.6 | -7.6% |
| points | 0.5 | OVER | +130 to +169 | 42 | 12-30 | 28.6 | 40.0 | -21.3% |
| points | 0.5 | OVER | +170 to +249 | 34 | 8-26 | 23.5 | 33.6 | -22.7% |
| points | 0.5 | OVER | +250 or longer | 3 | 1-2 | 33.3 | 26.7 | +36.7% |
| points | 0.5 | UNDER | +100 to +129 | 34 | 13-21 | 38.2 | 47.2 | -12.5% |
| points | 0.5 | UNDER | +130 to +169 | 21 | 7-14 | 33.3 | 41.1 | -12.9% |
| points | 0.5 | UNDER | +170 to +249 | 14 | 6-8 | 42.9 | 34.6 | +30.1% |
| points | 1.5 | OVER | +100 to +129 | 2 | 1-1 | 50.0 | 45.5 | +12.5% |
| points | 1.5 | OVER | +130 to +169 | 3 | 1-2 | 33.3 | 41.1 | +1.0% |
| points | 1.5 | OVER | +170 to +249 | 13 | 7-6 | 53.8 | 32.9 | +71.3% |
| points | 1.5 | OVER | +250 or longer | 52 | 10-42 | 19.2 | 16.2 | +11.7% |
| points | 2.5 | OVER | +250 or longer | 13 | 0-13 | 0.0 | 12.1 | -100.0% |
| sog | 1.5 | OVER | +100 to +129 | 142 | 66-76 | 46.5 | 47.6 | +5.4% |
| sog | 1.5 | OVER | +130 to +169 | 45 | 17-28 | 37.8 | 41.6 | -4.8% |
| sog | 1.5 | OVER | +170 to +249 | 5 | 1-4 | 20.0 | 34.7 | -37.0% |
| sog | 1.5 | OVER | +250 or longer | 1 | 1-0 | 100.0 | 22.9 | +450.0% |
| sog | 1.5 | UNDER | +100 to +129 | 199 | 85-114 | 42.7 | 47.0 | -2.7% |
| sog | 1.5 | UNDER | +130 to +169 | 108 | 42-66 | 38.9 | 41.0 | -0.6% |
| sog | 1.5 | UNDER | +170 to +249 | 48 | 12-36 | 25.0 | 33.9 | -22.3% |
| sog | 1.5 | UNDER | +250 or longer | 18 | 4-14 | 22.2 | 25.4 | -14.2% |
| sog | 2.5 | OVER | +100 to +129 | 150 | 61-89 | 40.7 | 46.4 | -3.0% |
| sog | 2.5 | OVER | +130 to +169 | 223 | 71-152 | 31.8 | 40.5 | -13.0% |
| sog | 2.5 | OVER | +170 to +249 | 307 | 97-210 | 31.6 | 33.1 | +4.9% |
| sog | 2.5 | OVER | +250 or longer | 171 | 40-131 | 23.4 | 24.9 | -2.8% |
| sog | 2.5 | UNDER | +100 to +129 | 65 | 27-38 | 41.5 | 47.1 | -6.6% |
| sog | 2.5 | UNDER | +130 to +169 | 23 | 10-13 | 43.5 | 40.8 | +11.2% |
| sog | 2.5 | UNDER | +170 to +249 | 11 | 5-6 | 45.5 | 34.5 | +45.5% |
| sog | 2.5 | UNDER | +250 or longer | 1 | 0-1 | 0.0 | 28.1 | -100.0% |
| sog | 3.5 | OVER | +100 to +129 | 26 | 11-15 | 42.3 | 46.3 | -2.6% |
| sog | 3.5 | OVER | +130 to +169 | 40 | 12-28 | 30.0 | 39.9 | -16.7% |
| sog | 3.5 | OVER | +170 to +249 | 68 | 17-51 | 25.0 | 32.2 | -13.8% |
| sog | 3.5 | OVER | +250 or longer | 512 | 77-435 | 15.0 | 17.5 | +2.7% |
| sog | 3.5 | UNDER | +100 to +129 | 9 | 3-6 | 33.3 | 47.2 | -25.3% |

## SOG Over 1.5: model-underdog sides by fair odds

The same sides for this one line, tracked on their own (readiness above).

Positive EV, operator's books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 58 | 23-35 | 39.7 | 49.0 | -14.6% |
| +110 to +119 | 31 | 19-12 | 61.3 | 46.6 | +39.0% |
| +120 to +129 | 14 | 9-5 | 64.3 | 44.9 | +51.6% |
| +130 to +169 | 29 | 13-16 | 44.8 | 41.5 | +11.0% |
| +170 to +249 | 2 | 0-2 | 0.0 | 34.5 | -100.0% |

Positive EV, all books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 77 | 27-50 | 35.1 | 49.0 | -24.0% |
| +110 to +119 | 42 | 25-17 | 59.5 | 46.6 | +34.4% |
| +120 to +129 | 23 | 14-9 | 60.9 | 44.7 | +50.6% |
| +130 to +169 | 45 | 17-28 | 37.8 | 41.6 | -4.8% |
| +170 to +249 | 5 | 1-4 | 20.0 | 34.7 | -37.0% |
| +250 or longer | 1 | 1-0 | 100.0 | 22.9 | +450.0% |

Any EV, operator's books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 145 | 67-78 | 46.2 | 48.9 | -9.4% |
| +110 to +119 | 129 | 66-63 | 51.2 | 46.6 | +4.6% |
| +120 to +129 | 102 | 50-52 | 49.0 | 44.7 | +2.9% |
| +130 to +169 | 220 | 102-118 | 46.4 | 40.7 | +3.5% |
| +170 to +249 | 120 | 43-77 | 35.8 | 34.2 | -16.6% |
| +250 or longer | 18 | 6-12 | 33.3 | 25.2 | -12.3% |

## Every underdog side, any EV — operator's books

Context: the same sides without the positive-EV condition.

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 88 | 36-52 | 40.9 | 47.0 | -16.0% |
| points | OVER | +130 to +169 | 108 | 41-67 | 38.0 | 40.5 | -9.7% |
| points | OVER | +170 to +249 | 118 | 43-75 | 36.4 | 33.0 | +1.4% |
| points | OVER | +250 or longer | 863 | 77-786 | 8.9 | 9.2 | -44.3% |
| points | UNDER | +100 to +129 | 68 | 35-33 | 51.5 | 47.1 | +7.8% |
| points | UNDER | +130 to +169 | 53 | 22-31 | 41.5 | 40.6 | +0.1% |
| points | UNDER | +170 to +249 | 48 | 16-32 | 33.3 | 33.7 | -5.0% |
| points | UNDER | +250 or longer | 9 | 1-8 | 11.1 | 24.0 | -63.0% |
| sog | OVER | +100 to +129 | 672 | 314-358 | 46.7 | 46.7 | -2.1% |
| sog | OVER | +130 to +169 | 736 | 286-450 | 38.9 | 40.3 | -7.2% |
| sog | OVER | +170 to +249 | 1017 | 348-669 | 34.2 | 33.0 | -4.3% |
| sog | OVER | +250 or longer | 3708 | 648-3060 | 17.5 | 16.0 | -14.8% |
| sog | UNDER | +100 to +129 | 667 | 322-345 | 48.3 | 46.8 | -2.8% |
| sog | UNDER | +130 to +169 | 656 | 282-374 | 43.0 | 40.2 | -6.7% |
| sog | UNDER | +170 to +249 | 688 | 227-461 | 33.0 | 33.3 | -29.0% |
| sog | UNDER | +250 or longer | 510 | 133-377 | 26.1 | 21.5 | -33.8% |

Return is profit per unit at the stated price; Model % is the model's mean probability for the side. Small cells move by chance: about +/-10 points of return at 100 picks.
