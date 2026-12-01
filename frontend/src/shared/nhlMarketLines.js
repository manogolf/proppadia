// NHL model and market rows from /api/nhl/market-lines (NHL Backlog P2.69).
// Lines and marks are operator decisions of 2026-11-30: long Overs look better than
// they are, so only these lines are shown, and a mark gives the input watch's reason.
export const SITE_LINES = { shots_on_goal: [1.5, 2.5], player_points: [0.5] };
export const WATCH_LABELS = {
  LISTED_OUT: "Listed out tonight",
  MAY_NOT_PLAY: "May not play: check his status",
  SKIP_ROLE_CHANGE: "Skip: model behind a role change",
  UNEXPLAINED_GAP: "Check news: unexplained gap",
  ROLE_MODEL_BEHIND: "Role change: model may be behind",
  ROLE_MODEL_AHEAD: "Role change: model ahead of market",
  ROLE_MIXED: "Role change: mixed",
};
export const THIN_MARKET_BOOKS = 2;

function finite(value) {
  if (value == null || value === "") return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

export function americanFromDecimal(decimal) {
  const d = finite(decimal);
  if (d == null || d <= 1) return null;
  return d >= 2 ? Math.round((d - 1) * 100) : -Math.round(100 / (d - 1));
}

export function formatAmerican(price) {
  return price == null ? "" : price > 0 ? `+${price}` : String(price);
}

export function siteRows(rows, prop) {
  return (rows || []).filter(
    (row) =>
      row?.prop === prop &&
      (SITE_LINES[prop] || []).includes(finite(row.line)) &&
      finite(row.model_p_over) != null &&
      finite(row.market_p_over) != null
  );
}

// The watch's reason is about the model's side of the row; thin means few books priced it.
export function rowMarks(row) {
  const marks = [];
  if (WATCH_LABELS[row?.watch_note]) marks.push(WATCH_LABELS[row.watch_note]);
  const books = finite(row?.market_books);
  if (books != null && books <= THIN_MARKET_BOOKS) {
    marks.push(`Thin market: ${books} ${books === 1 ? "book" : "books"}`);
  }
  return marks;
}

// Both sides of one row: model and no-vig market probability, edge, best price.
export function marketSides(row) {
  const model = finite(row?.model_p_over);
  const market = finite(row?.market_p_over);
  if (model == null || market == null) return [];
  return [
    { side: "Over", model, market, edge: model - market, price: americanFromDecimal(row.best_over_decimal), book: row.best_over_book || "" },
    { side: "Under", model: 1 - model, market: 1 - market, edge: market - model, price: americanFromDecimal(row.best_under_decimal), book: row.best_under_book || "" },
  ];
}

// Each player's best side with a positive edge and a price, largest edges first.
export function topEdges(rows, prop, limit = 10) {
  const best = new Map();
  for (const row of siteRows(rows, prop)) {
    for (const side of marketSides(row)) {
      if (side.edge <= 0 || side.price == null) continue;
      const key = `${row.game_id}|${row.player_id}`;
      const prior = best.get(key);
      if (!prior || side.edge > prior.edge) best.set(key, { ...side, row, line: finite(row.line), marks: rowMarks(row) });
    }
  }
  return [...best.values()].sort((a, b) => b.edge - a.edge || b.model - a.model).slice(0, limit);
}

// Over-side market per player line, for the board snapshot.
export function overMarketMap(rows, prop) {
  const out = new Map();
  for (const row of siteRows(rows, prop)) {
    out.set(`${row.player_id}|${row.game_id}|${finite(row.line)}`, {
      marketProbability: finite(row.market_p_over),
      priceOver: americanFromDecimal(row.best_over_decimal),
    });
  }
  return out;
}
