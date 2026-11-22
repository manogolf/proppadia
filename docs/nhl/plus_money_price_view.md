# NHL plus-money price view (through 2026-11-21)

Rebuilt weekly with the model evaluation. The subject is the model's underdog side: every side of a graded production pick whose model fair odds are plus money (the model gives it under 50%), banded by those fair odds, as the 8rain fair-odds filter would show it at +100 or longer. Each side is settled at one unit at the best quoted price before the prediction, at the operator's books (BetOnline, Novig, Kalshi, Pinnacle) and across all books (members' view). Positive EV means the book's price is longer than the model's fair price. Every side and price is in `priced_rows.csv` under `artifacts/analysis/nhl/price_view/weekly_2026-11-21/`. Collection only: no filter is chosen from these tables until the readiness counts are met.

- Points: goals + assists model (`2f0824cf…`), 5 slates (2026-11-16 to 2026-11-21).
- SOG: `NHL_SOG_COUNT_HGB_V2`, 6 slates from 2026-11-15.

## Readiness

Positive-EV underdog sides at the operator's books; a market is ready for evaluation when every fair-odds band has 100.

| Market | Fair odds | Picks | Needed | Ready |
|---|---|---|---|---|
| sog | +100 to +129 | 16 | 100 | no |
| sog | +130 to +169 | 11 | 100 | no |
| sog | +170 to +249 | 17 | 100 | no |
| sog | +250 or longer | 25 | 100 | no |
| points | +100 to +129 | 83 | 100 | no |
| points | +130 to +169 | 81 | 100 | no |
| points | +170 to +249 | 41 | 100 | no |
| points | +250 or longer | 83 | 100 | no |
| sog over 1.5 | +100 to +109 | 3 | 100 | no |
| sog over 1.5 | +110 to +119 | 3 | 100 | no |
| sog over 1.5 | +120 to +129 | 0 | 100 | no |
| sog over 1.5 | +130 to +169 | 1 | 100 | no |
| sog over 1.5 | +170 to +249 | 0 | 100 | no |
| sog over 1.5 | +250 or longer | 0 | 100 | no |

## Underdog sides with positive EV — operator's books

By fair odds:

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 34 | 20-14 | 58.8 | 46.6 | +35.9% |
| points | OVER | +130 to +169 | 44 | 15-29 | 34.1 | 40.3 | -9.5% |
| points | OVER | +170 to +249 | 29 | 3-26 | 10.3 | 33.8 | -69.6% |
| points | OVER | +250 or longer | 78 | 6-72 | 7.7 | 14.5 | -48.5% |
| points | UNDER | +100 to +129 | 49 | 21-28 | 42.9 | 46.9 | +0.1% |
| points | UNDER | +130 to +169 | 37 | 13-24 | 35.1 | 40.6 | -7.3% |
| points | UNDER | +170 to +249 | 12 | 2-10 | 16.7 | 34.7 | -50.9% |
| points | UNDER | +250 or longer | 5 | 2-3 | 40.0 | 26.7 | +60.4% |
| sog | OVER | +100 to +129 | 10 | 4-6 | 40.0 | 47.4 | -7.9% |
| sog | OVER | +130 to +169 | 7 | 2-5 | 28.6 | 40.5 | -21.7% |
| sog | OVER | +170 to +249 | 17 | 4-13 | 23.5 | 33.7 | -27.7% |
| sog | OVER | +250 or longer | 25 | 3-22 | 12.0 | 18.5 | -42.2% |
| sog | UNDER | +100 to +129 | 6 | 0-6 | 0.0 | 47.3 | -100.0% |
| sog | UNDER | +130 to +169 | 4 | 1-3 | 25.0 | 42.9 | -37.5% |

By line, side and fair odds:

| market | line | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|---|
| points | 0.5 | OVER | +100 to +129 | 33 | 20-13 | 60.6 | 46.6 | +40.0% |
| points | 0.5 | OVER | +130 to +169 | 39 | 13-26 | 33.3 | 40.5 | -12.4% |
| points | 0.5 | OVER | +170 to +249 | 20 | 1-19 | 5.0 | 34.4 | -85.3% |
| points | 0.5 | UNDER | +100 to +129 | 49 | 21-28 | 42.9 | 46.9 | +0.1% |
| points | 0.5 | UNDER | +130 to +169 | 37 | 13-24 | 35.1 | 40.6 | -7.3% |
| points | 0.5 | UNDER | +170 to +249 | 12 | 2-10 | 16.7 | 34.7 | -50.9% |
| points | 0.5 | UNDER | +250 or longer | 5 | 2-3 | 40.0 | 26.7 | +60.4% |
| points | 1.5 | OVER | +100 to +129 | 1 | 0-1 | 0.0 | 48.5 | -100.0% |
| points | 1.5 | OVER | +130 to +169 | 5 | 2-3 | 40.0 | 38.5 | +13.2% |
| points | 1.5 | OVER | +170 to +249 | 9 | 2-7 | 22.2 | 32.6 | -34.7% |
| points | 1.5 | OVER | +250 or longer | 60 | 5-55 | 8.3 | 15.2 | -45.9% |
| points | 2.5 | OVER | +250 or longer | 18 | 1-17 | 5.6 | 12.1 | -57.3% |
| sog | 1.5 | OVER | +100 to +129 | 6 | 2-4 | 33.3 | 47.5 | -23.3% |
| sog | 1.5 | OVER | +130 to +169 | 1 | 0-1 | 0.0 | 41.5 | -100.0% |
| sog | 1.5 | UNDER | +100 to +129 | 4 | 0-4 | 0.0 | 47.5 | -100.0% |
| sog | 1.5 | UNDER | +130 to +169 | 2 | 1-1 | 50.0 | 42.8 | +25.0% |
| sog | 2.5 | OVER | +100 to +129 | 4 | 2-2 | 50.0 | 47.1 | +15.2% |
| sog | 2.5 | OVER | +130 to +169 | 5 | 2-3 | 40.0 | 40.6 | +9.6% |
| sog | 2.5 | OVER | +170 to +249 | 16 | 4-12 | 25.0 | 33.8 | -23.1% |
| sog | 2.5 | OVER | +250 or longer | 7 | 1-6 | 14.3 | 25.2 | -45.0% |
| sog | 2.5 | UNDER | +100 to +129 | 2 | 0-2 | 0.0 | 46.8 | -100.0% |
| sog | 2.5 | UNDER | +130 to +169 | 2 | 0-2 | 0.0 | 43.0 | -100.0% |
| sog | 3.5 | OVER | +130 to +169 | 1 | 0-1 | 0.0 | 38.9 | -100.0% |
| sog | 3.5 | OVER | +170 to +249 | 1 | 0-1 | 0.0 | 31.5 | -100.0% |
| sog | 3.5 | OVER | +250 or longer | 18 | 2-16 | 11.1 | 15.8 | -41.1% |

## Underdog sides with positive EV — all books

By fair odds:

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 36 | 21-15 | 58.3 | 46.6 | +35.5% |
| points | OVER | +130 to +169 | 58 | 19-39 | 32.8 | 40.0 | -11.8% |
| points | OVER | +170 to +249 | 70 | 17-53 | 24.3 | 33.1 | -20.9% |
| points | OVER | +250 or longer | 129 | 18-111 | 14.0 | 14.3 | -14.0% |
| points | UNDER | +100 to +129 | 58 | 25-33 | 43.1 | 46.9 | -0.1% |
| points | UNDER | +130 to +169 | 39 | 13-26 | 33.3 | 40.6 | -11.9% |
| points | UNDER | +170 to +249 | 13 | 2-11 | 15.4 | 34.6 | -54.7% |
| points | UNDER | +250 or longer | 5 | 2-3 | 40.0 | 26.7 | +60.4% |
| sog | OVER | +100 to +129 | 12 | 4-8 | 33.3 | 47.4 | -23.0% |
| sog | OVER | +130 to +169 | 9 | 2-7 | 22.2 | 40.9 | -37.8% |
| sog | OVER | +170 to +249 | 20 | 6-14 | 30.0 | 33.7 | -7.6% |
| sog | OVER | +250 or longer | 42 | 7-35 | 16.7 | 18.4 | +3.5% |
| sog | UNDER | +100 to +129 | 10 | 1-9 | 10.0 | 46.7 | -78.0% |
| sog | UNDER | +130 to +169 | 8 | 1-7 | 12.5 | 41.7 | -68.8% |
| sog | UNDER | +170 to +249 | 2 | 1-1 | 50.0 | 33.3 | +75.0% |

By line, side and fair odds:

| market | line | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|---|
| points | 0.5 | OVER | +100 to +129 | 35 | 21-14 | 60.0 | 46.6 | +39.3% |
| points | 0.5 | OVER | +130 to +169 | 53 | 17-36 | 32.1 | 40.1 | -14.2% |
| points | 0.5 | OVER | +170 to +249 | 58 | 13-45 | 22.4 | 33.3 | -26.9% |
| points | 0.5 | OVER | +250 or longer | 2 | 2-0 | 100.0 | 27.6 | +265.0% |
| points | 0.5 | UNDER | +100 to +129 | 58 | 25-33 | 43.1 | 46.9 | -0.1% |
| points | 0.5 | UNDER | +130 to +169 | 39 | 13-26 | 33.3 | 40.6 | -11.9% |
| points | 0.5 | UNDER | +170 to +249 | 13 | 2-11 | 15.4 | 34.6 | -54.7% |
| points | 0.5 | UNDER | +250 or longer | 5 | 2-3 | 40.0 | 26.7 | +60.4% |
| points | 1.5 | OVER | +100 to +129 | 1 | 0-1 | 0.0 | 48.5 | -100.0% |
| points | 1.5 | OVER | +130 to +169 | 5 | 2-3 | 40.0 | 38.5 | +13.6% |
| points | 1.5 | OVER | +170 to +249 | 12 | 4-8 | 33.3 | 32.2 | +7.9% |
| points | 1.5 | OVER | +250 or longer | 99 | 15-84 | 15.2 | 15.4 | -3.0% |
| points | 2.5 | OVER | +250 or longer | 28 | 1-27 | 3.6 | 9.4 | -72.5% |
| sog | 1.5 | OVER | +100 to +129 | 8 | 2-6 | 25.0 | 47.5 | -42.1% |
| sog | 1.5 | OVER | +130 to +169 | 2 | 0-2 | 0.0 | 42.4 | -100.0% |
| sog | 1.5 | OVER | +250 or longer | 1 | 1-0 | 100.0 | 22.9 | +450.0% |
| sog | 1.5 | UNDER | +100 to +129 | 5 | 1-4 | 20.0 | 47.2 | -56.0% |
| sog | 1.5 | UNDER | +130 to +169 | 6 | 1-5 | 16.7 | 41.2 | -58.3% |
| sog | 1.5 | UNDER | +170 to +249 | 2 | 1-1 | 50.0 | 33.3 | +75.0% |
| sog | 2.5 | OVER | +100 to +129 | 4 | 2-2 | 50.0 | 47.1 | +15.2% |
| sog | 2.5 | OVER | +130 to +169 | 6 | 2-4 | 33.3 | 40.8 | -6.7% |
| sog | 2.5 | OVER | +170 to +249 | 19 | 6-13 | 31.6 | 33.8 | -2.7% |
| sog | 2.5 | OVER | +250 or longer | 16 | 2-14 | 12.5 | 23.6 | -46.2% |
| sog | 2.5 | UNDER | +100 to +129 | 4 | 0-4 | 0.0 | 45.8 | -100.0% |
| sog | 2.5 | UNDER | +130 to +169 | 2 | 0-2 | 0.0 | 43.0 | -100.0% |
| sog | 3.5 | OVER | +130 to +169 | 1 | 0-1 | 0.0 | 38.9 | -100.0% |
| sog | 3.5 | OVER | +170 to +249 | 1 | 0-1 | 0.0 | 31.5 | -100.0% |
| sog | 3.5 | OVER | +250 or longer | 25 | 4-21 | 16.0 | 14.8 | +17.4% |
| sog | 3.5 | UNDER | +100 to +129 | 1 | 0-1 | 0.0 | 47.7 | -100.0% |

## SOG Over 1.5: model-underdog sides by fair odds

The same sides for this one line, tracked on their own (readiness above).

Positive EV, operator's books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 3 | 0-3 | 0.0 | 48.8 | -100.0% |
| +110 to +119 | 3 | 2-1 | 66.7 | 46.2 | +53.3% |
| +130 to +169 | 1 | 0-1 | 0.0 | 41.5 | -100.0% |

Positive EV, all books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 4 | 0-4 | 0.0 | 48.9 | -100.0% |
| +110 to +119 | 4 | 2-2 | 50.0 | 46.1 | +15.8% |
| +130 to +169 | 2 | 0-2 | 0.0 | 42.4 | -100.0% |
| +250 or longer | 1 | 1-0 | 100.0 | 22.9 | +450.0% |

Any EV, operator's books:

| fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|
| +100 to +109 | 7 | 2-5 | 28.6 | 49.2 | -45.2% |
| +110 to +119 | 5 | 4-1 | 80.0 | 46.4 | +62.5% |
| +130 to +169 | 10 | 4-6 | 40.0 | 41.3 | -11.6% |
| +170 to +249 | 9 | 4-5 | 44.4 | 32.9 | -0.9% |
| +250 or longer | 1 | 0-1 | 0.0 | 26.1 | -100.0% |

## Every underdog side, any EV — operator's books

Context: the same sides without the positive-EV condition.

| market | side | fair_band | Picks | W-L | Win % | Model % | Return |
|---|---|---|---|---|---|---|---|
| points | OVER | +100 to +129 | 119 | 55-64 | 46.2 | 46.9 | -6.2% |
| points | OVER | +130 to +169 | 172 | 83-89 | 48.3 | 40.2 | +9.2% |
| points | OVER | +170 to +249 | 191 | 81-110 | 42.4 | 33.4 | +10.0% |
| points | OVER | +250 or longer | 1420 | 160-1260 | 11.3 | 8.2 | -18.6% |
| points | UNDER | +100 to +129 | 121 | 50-71 | 41.3 | 46.7 | -10.7% |
| points | UNDER | +130 to +169 | 81 | 26-55 | 32.1 | 40.5 | -22.5% |
| points | UNDER | +170 to +249 | 40 | 11-29 | 27.5 | 33.4 | -21.9% |
| points | UNDER | +250 or longer | 15 | 4-11 | 26.7 | 25.9 | -6.1% |
| sog | OVER | +100 to +129 | 18 | 9-9 | 50.0 | 47.7 | +3.2% |
| sog | OVER | +130 to +169 | 25 | 10-15 | 40.0 | 40.5 | -5.2% |
| sog | OVER | +170 to +249 | 52 | 25-27 | 48.1 | 33.3 | +26.8% |
| sog | OVER | +250 or longer | 156 | 26-130 | 16.7 | 15.4 | -14.2% |
| sog | UNDER | +100 to +129 | 26 | 10-16 | 38.5 | 46.8 | -26.7% |
| sog | UNDER | +130 to +169 | 33 | 11-22 | 33.3 | 40.3 | -25.7% |
| sog | UNDER | +170 to +249 | 11 | 3-8 | 27.3 | 33.7 | -37.6% |
| sog | UNDER | +250 or longer | 5 | 0-5 | 0.0 | 21.0 | -100.0% |

Return is profit per unit at the stated price; Model % is the model's mean probability for the side. Small cells move by chance: about +/-10 points of return at 100 picks.
