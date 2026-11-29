# NHL plus-money price view (through 2026-11-28)

Rebuilt weekly with the model evaluation. The subject is the model's underdog side: every side of a graded production pick whose model fair odds are plus money (the model gives it under 50%), banded by those fair odds, as the 8rain fair-odds filter would show it at +100 or longer. Each side is settled at one unit at the best quoted price before the prediction, at the operator's books (BetOnline, Novig, Kalshi, Pinnacle) and across all books (members' view). Positive EV means the book's price is longer than the model's fair price. Every side and price is in `priced_rows.csv` under `artifacts/analysis/nhl/price_view/weekly_2026-11-28/`. Collection only: no filter is chosen from these tables until the readiness counts are met.

- Points: goals + assists model (`2f0824cf…`), 11 slates (2026-11-16 to 2026-11-28).
- SOG: `NHL_SOG_COUNT_HGB_V2`, 12 slates from 2026-11-15.

## Readiness

Positive-EV underdog sides at the operator's books; a market is ready for evaluation when every fair-odds band has 100.

| Market | Fair odds | Picks | Needed | Ready |
|---|---|---|---|---|
| sog | +100 to +129 | 243 | 100 | yes |
| sog | +130 to +169 | 158 | 100 | yes |
| sog | +170 to +249 | 154 | 100 | yes |
| sog | +250 or longer | 213 | 100 | yes |
| points | +100 to +129 | 217 | 100 | yes |
| points | +130 to +169 | 168 | 100 | yes |
| points | +170 to +249 | 72 | 100 | no |
| points | +250 or longer | 168 | 100 | yes |
| sog over 1.5 | +100 to +109 | 37 | 100 | no |
| sog over 1.5 | +110 to +119 | 21 | 100 | no |
| sog over 1.5 | +120 to +129 | 6 | 100 | no |
| sog over 1.5 | +130 to +169 | 18 | 100 | no |
| sog over 1.5 | +170 to +249 | 0 | 100 | no |
| sog over 1.5 | +250 or longer | 0 | 100 | no |

## Underdog sides with positive EV — operator's books

By fair odds:

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 81 | 42-39 | 51.8 | 46.7 | +18.7% |
| points | OVER | +130 to +169 | 75 | 28-47 | 37.3 | 40.3 | -0.4% |
| points | OVER | +170 to +249 | 45 | 11-34 | 24.4 | 33.6 | -25.1% |
| points | OVER | +250 or longer | 160 | 18-142 | 11.2 | 15.1 | -20.7% |
| points | UNDER | +100 to +129 | 136 | 63-73 | 46.3 | 46.9 | +6.4% |
| points | UNDER | +130 to +169 | 93 | 43-50 | 46.2 | 40.6 | +20.6% |
| points | UNDER | +170 to +249 | 27 | 7-20 | 25.9 | 34.2 | -17.5% |
| points | UNDER | +250 or longer | 8 | 2-6 | 25.0 | 26.1 | +0.2% |
| sog | OVER | +100 to +129 | 156 | 69-87 | 44.2 | 47.1 | +1.1% |
| sog | OVER | +130 to +169 | 134 | 48-86 | 35.8 | 40.5 | -3.5% |
| sog | OVER | +170 to +249 | 147 | 33-114 | 22.4 | 33.2 | -25.5% |
| sog | OVER | +250 or longer | 213 | 28-185 | 13.2 | 19.1 | -15.4% |
| sog | UNDER | +100 to +129 | 87 | 33-54 | 37.9 | 47.1 | -15.2% |
| sog | UNDER | +130 to +169 | 24 | 8-16 | 33.3 | 41.7 | -15.8% |
| sog | UNDER | +170 to +249 | 7 | 1-6 | 14.3 | 34.0 | -53.1% |

By line, side and fair odds:

| market | line | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|---|
| points | 0.5 | OVER | +100 to +129 | 76 | 42-34 | 55.3 | 46.7 | +26.5% |
| points | 0.5 | OVER | +130 to +169 | 65 | 23-42 | 35.4 | 40.5 | -7.6% |
| points | 0.5 | OVER | +170 to +249 | 26 | 5-21 | 19.2 | 34.6 | -43.6% |
| points | 0.5 | UNDER | +100 to +129 | 136 | 63-73 | 46.3 | 46.9 | +6.4% |
| points | 0.5 | UNDER | +130 to +169 | 93 | 43-50 | 46.2 | 40.6 | +20.6% |
| points | 0.5 | UNDER | +170 to +249 | 27 | 7-20 | 25.9 | 34.2 | -17.5% |
| points | 0.5 | UNDER | +250 or longer | 8 | 2-6 | 25.0 | 26.1 | +0.2% |
| points | 1.5 | OVER | +100 to +129 | 5 | 0-5 | 0.0 | 46.8 | -100.0% |
| points | 1.5 | OVER | +130 to +169 | 10 | 5-5 | 50.0 | 39.0 | +46.5% |
| points | 1.5 | OVER | +170 to +249 | 19 | 6-13 | 31.6 | 32.3 | +0.1% |
| points | 1.5 | OVER | +250 or longer | 119 | 16-103 | 13.5 | 16.4 | -8.3% |
| points | 2.5 | OVER | +250 or longer | 41 | 2-39 | 4.9 | 11.6 | -56.9% |
| sog | 1.5 | OVER | +100 to +129 | 64 | 34-30 | 53.1 | 47.9 | +19.3% |
| sog | 1.5 | OVER | +130 to +169 | 18 | 8-10 | 44.4 | 41.6 | +8.9% |
| sog | 1.5 | UNDER | +100 to +129 | 61 | 19-42 | 31.1 | 47.1 | -29.5% |
| sog | 1.5 | UNDER | +130 to +169 | 18 | 6-12 | 33.3 | 42.0 | -17.7% |
| sog | 1.5 | UNDER | +170 to +249 | 4 | 0-4 | 0.0 | 34.2 | -100.0% |
| sog | 2.5 | OVER | +100 to +129 | 75 | 28-47 | 37.3 | 46.7 | -13.1% |
| sog | 2.5 | OVER | +130 to +169 | 96 | 34-62 | 35.4 | 40.4 | -2.6% |
| sog | 2.5 | OVER | +170 to +249 | 118 | 26-92 | 22.0 | 33.4 | -27.4% |
| sog | 2.5 | OVER | +250 or longer | 52 | 7-45 | 13.5 | 25.7 | -46.6% |
| sog | 2.5 | UNDER | +100 to +129 | 23 | 13-10 | 56.5 | 47.4 | +24.0% |
| sog | 2.5 | UNDER | +130 to +169 | 6 | 2-4 | 33.3 | 40.7 | -10.0% |
| sog | 2.5 | UNDER | +170 to +249 | 3 | 1-2 | 33.3 | 33.8 | +9.3% |
| sog | 3.5 | OVER | +100 to +129 | 17 | 7-10 | 41.2 | 46.4 | -5.0% |
| sog | 3.5 | OVER | +130 to +169 | 20 | 6-14 | 30.0 | 40.1 | -18.9% |
| sog | 3.5 | OVER | +170 to +249 | 29 | 7-22 | 24.1 | 32.5 | -17.8% |
| sog | 3.5 | OVER | +250 or longer | 161 | 21-140 | 13.0 | 17.0 | -5.3% |
| sog | 3.5 | UNDER | +100 to +129 | 3 | 1-2 | 33.3 | 46.8 | -24.3% |

## Underdog sides with positive EV — all books

By fair odds:

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 90 | 45-45 | 50.0 | 46.7 | +14.9% |
| points | OVER | +130 to +169 | 107 | 40-67 | 37.4 | 39.9 | +1.6% |
| points | OVER | +170 to +249 | 151 | 45-106 | 29.8 | 33.1 | -3.7% |
| points | OVER | +250 or longer | 277 | 40-237 | 14.4 | 14.9 | -1.6% |
| points | UNDER | +100 to +129 | 147 | 68-79 | 46.3 | 46.8 | +6.8% |
| points | UNDER | +130 to +169 | 100 | 44-56 | 44.0 | 40.6 | +16.6% |
| points | UNDER | +170 to +249 | 34 | 9-25 | 26.5 | 34.1 | -16.7% |
| points | UNDER | +250 or longer | 12 | 2-10 | 16.7 | 26.6 | -33.2% |
| sog | OVER | +100 to +129 | 178 | 77-101 | 43.3 | 47.1 | -0.4% |
| sog | OVER | +130 to +169 | 159 | 51-108 | 32.1 | 40.5 | -12.4% |
| sog | OVER | +170 to +249 | 213 | 56-157 | 26.3 | 33.1 | -12.3% |
| sog | OVER | +250 or longer | 389 | 60-329 | 15.4 | 19.3 | -8.1% |
| sog | UNDER | +100 to +129 | 125 | 54-71 | 43.2 | 47.1 | -3.0% |
| sog | UNDER | +130 to +169 | 68 | 25-43 | 36.8 | 40.7 | -3.5% |
| sog | UNDER | +170 to +249 | 44 | 13-31 | 29.5 | 34.4 | -7.6% |
| sog | UNDER | +250 or longer | 7 | 1-6 | 14.3 | 27.5 | -47.1% |

By line, side and fair odds:

| market | line | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|---|
| points | 0.5 | OVER | +100 to +129 | 85 | 45-40 | 52.9 | 46.7 | +21.6% |
| points | 0.5 | OVER | +130 to +169 | 97 | 35-62 | 36.1 | 40.0 | -3.1% |
| points | 0.5 | OVER | +170 to +249 | 128 | 37-91 | 28.9 | 33.2 | -6.9% |
| points | 0.5 | OVER | +250 or longer | 8 | 3-5 | 37.5 | 27.5 | +38.1% |
| points | 0.5 | UNDER | +100 to +129 | 147 | 68-79 | 46.3 | 46.8 | +6.8% |
| points | 0.5 | UNDER | +130 to +169 | 100 | 44-56 | 44.0 | 40.6 | +16.6% |
| points | 0.5 | UNDER | +170 to +249 | 34 | 9-25 | 26.5 | 34.1 | -16.7% |
| points | 0.5 | UNDER | +250 or longer | 12 | 2-10 | 16.7 | 26.6 | -33.2% |
| points | 1.5 | OVER | +100 to +129 | 5 | 0-5 | 0.0 | 46.8 | -100.0% |
| points | 1.5 | OVER | +130 to +169 | 10 | 5-5 | 50.0 | 39.0 | +46.7% |
| points | 1.5 | OVER | +170 to +249 | 23 | 8-15 | 34.8 | 32.1 | +14.3% |
| points | 1.5 | OVER | +250 or longer | 204 | 35-169 | 17.2 | 16.1 | +19.5% |
| points | 2.5 | OVER | +250 or longer | 65 | 2-63 | 3.1 | 9.4 | -72.8% |
| sog | 1.5 | OVER | +100 to +129 | 80 | 40-40 | 50.0 | 47.8 | +12.8% |
| sog | 1.5 | OVER | +130 to +169 | 24 | 10-14 | 41.7 | 41.8 | +1.7% |
| sog | 1.5 | OVER | +170 to +249 | 1 | 1-0 | 100.0 | 36.0 | +215.0% |
| sog | 1.5 | OVER | +250 or longer | 1 | 1-0 | 100.0 | 22.9 | +450.0% |
| sog | 1.5 | UNDER | +100 to +129 | 91 | 37-54 | 40.7 | 47.1 | -8.5% |
| sog | 1.5 | UNDER | +130 to +169 | 59 | 22-37 | 37.3 | 40.8 | -2.3% |
| sog | 1.5 | UNDER | +170 to +249 | 36 | 9-27 | 25.0 | 34.3 | -23.5% |
| sog | 1.5 | UNDER | +250 or longer | 6 | 1-5 | 16.7 | 27.4 | -38.3% |
| sog | 2.5 | OVER | +100 to +129 | 81 | 30-51 | 37.0 | 46.6 | -12.6% |
| sog | 2.5 | OVER | +130 to +169 | 112 | 35-77 | 31.2 | 40.4 | -12.4% |
| sog | 2.5 | OVER | +170 to +249 | 172 | 45-127 | 26.2 | 33.2 | -13.6% |
| sog | 2.5 | OVER | +250 or longer | 104 | 19-85 | 18.3 | 24.9 | -24.2% |
| sog | 2.5 | UNDER | +100 to +129 | 29 | 15-14 | 51.7 | 47.0 | +15.9% |
| sog | 2.5 | UNDER | +130 to +169 | 9 | 3-6 | 33.3 | 40.6 | -11.1% |
| sog | 2.5 | UNDER | +170 to +249 | 8 | 4-4 | 50.0 | 34.7 | +63.7% |
| sog | 2.5 | UNDER | +250 or longer | 1 | 0-1 | 0.0 | 28.1 | -100.0% |
| sog | 3.5 | OVER | +100 to +129 | 17 | 7-10 | 41.2 | 46.4 | -4.5% |
| sog | 3.5 | OVER | +130 to +169 | 23 | 6-17 | 26.1 | 39.7 | -27.3% |
| sog | 3.5 | OVER | +170 to +249 | 40 | 10-30 | 25.0 | 32.4 | -12.4% |
| sog | 3.5 | OVER | +250 or longer | 284 | 40-244 | 14.1 | 17.2 | -3.8% |
| sog | 3.5 | UNDER | +100 to +129 | 5 | 2-3 | 40.0 | 47.6 | -11.6% |

## SOG Over 1.5: model-underdog sides by fair odds

The same sides for this one line, tracked on their own (readiness above).

Positive EV, operator's books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 37 | 13-24 | 35.1 | 49.1 | -23.9% |
| +110 to +119 | 21 | 16-5 | 76.2 | 46.6 | +73.1% |
| +120 to +129 | 6 | 5-1 | 83.3 | 44.9 | +96.7% |
| +130 to +169 | 18 | 8-10 | 44.4 | 41.6 | +8.9% |

Positive EV, all books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 44 | 13-31 | 29.5 | 49.1 | -35.8% |
| +110 to +119 | 27 | 20-7 | 74.1 | 46.6 | +68.0% |
| +120 to +129 | 9 | 7-2 | 77.8 | 44.8 | +85.3% |
| +130 to +169 | 24 | 10-14 | 41.7 | 41.8 | +1.7% |
| +170 to +249 | 1 | 1-0 | 100.0 | 36.0 | +215.0% |
| +250 or longer | 1 | 1-0 | 100.0 | 22.9 | +450.0% |

Any EV, operator's books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 88 | 42-46 | 47.7 | 49.0 | -7.0% |
| +110 to +119 | 78 | 46-32 | 59.0 | 46.6 | +21.9% |
| +120 to +129 | 54 | 23-31 | 42.6 | 44.6 | -10.2% |
| +130 to +169 | 100 | 49-51 | 49.0 | 40.8 | +10.2% |
| +170 to +249 | 65 | 24-41 | 36.9 | 34.2 | -13.3% |
| +250 or longer | 8 | 1-7 | 12.5 | 25.2 | -72.9% |

## Every underdog side, any EV — operator's books

Context: the same sides without the positive-EV condition.

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 297 | 137-160 | 46.1 | 46.7 | -6.4% |
| points | OVER | +130 to +169 | 350 | 156-194 | 44.6 | 40.2 | +0.5% |
| points | OVER | +170 to +249 | 370 | 149-221 | 40.3 | 33.3 | +4.2% |
| points | OVER | +250 or longer | 3072 | 300-2772 | 9.8 | 8.5 | -32.6% |
| points | UNDER | +100 to +129 | 277 | 122-155 | 44.0 | 46.7 | -4.8% |
| points | UNDER | +130 to +169 | 200 | 85-115 | 42.5 | 40.7 | +1.9% |
| points | UNDER | +170 to +249 | 91 | 28-63 | 30.8 | 33.3 | -12.0% |
| points | UNDER | +250 or longer | 35 | 10-25 | 28.6 | 24.8 | -1.2% |
| sog | OVER | +100 to +129 | 375 | 173-202 | 46.1 | 46.8 | -3.9% |
| sog | OVER | +130 to +169 | 376 | 146-230 | 38.8 | 40.3 | -7.3% |
| sog | OVER | +170 to +249 | 524 | 174-350 | 33.2 | 33.1 | -7.5% |
| sog | OVER | +250 or longer | 1943 | 334-1609 | 17.2 | 16.0 | -15.7% |
| sog | UNDER | +100 to +129 | 335 | 163-172 | 48.7 | 47.0 | -3.5% |
| sog | UNDER | +130 to +169 | 337 | 148-189 | 43.9 | 40.2 | -7.4% |
| sog | UNDER | +170 to +249 | 360 | 126-234 | 35.0 | 33.4 | -32.2% |
| sog | UNDER | +250 or longer | 270 | 75-195 | 27.8 | 21.2 | -39.9% |

Return is profit per unit at the stated price; Model % is the model's mean probability for the side. Small cells move by chance: about +/-10 points of return at 100 picks.
