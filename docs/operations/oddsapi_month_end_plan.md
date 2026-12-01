# Odds API month-end credit plan

Operator 2026-11-30: "On the 25th, we should assemble a list of options for credit pulls tokens and
decide what to automatically do on the last day." Run by the Claude app scheduled task
`oddsapi-month-end-credits` (9 AM PT on the 25th and on the last day of each month).

Credits do not carry over. The plan refills to 100,000 at 00:00 UTC on the 1st: 4 PM PT on the last
day of the month (5 PM in daylight time).

## How it works

1. **25th:** the task reports the balance, the credits routine captures need until the reset, and a
   ranked list of pulls that fit, each with cost, running time and exact command. It spends nothing.
2. **Operator decides** which pulls run on the last day, and in what order. The decision is written
   under "Decisions" below with the operator's words, and committed.
3. **Last day:** the task runs only the pulls decided for that month, in order, down to the floor. With
   no decision for that month it reports only and spends nothing.

## Rules for the last-day run

- Only commands listed under that month's heading with Status `APPROVED`; never edit them, add one or
  substitute another. Anything unclear: report and spend nothing.
- Every command carries `--credit-floor` of at least 1,500 (routine captures keep priority). Read
  the balance first, and again before each command.
- Start no command that cannot finish by 3:30 PM PT. A pull left unfinished stays resumable.
- `acquire_mlb_oddsapi_historical_player_props.py` skips a game by `<event id>__close.json` whatever markets
  that file holds: give each separately pulled market its own `--out-root`.
- Afterwards: set the Status, add the balance before and after, dates and games covered and the resume
  command, update the backlog item the pull belongs to, and commit locally (no generated data, no push).

## Decisions

One heading per month: `### YYYY-MM`, then Status (`APPROVED`, `DONE`, `PARTIAL`, `NOT RUN`), the operator's
words and date, and the commands in order.

None yet. The first list is due 2026-12-25 for 2026-12-31.
