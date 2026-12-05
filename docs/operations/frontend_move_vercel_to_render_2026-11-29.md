# Move the frontend from Vercel to Render (checklist, 2026-11-29)

Operator request 2026-11-29: host the frontend next to the FastAPI service on
Render, so one dashboard deploys both and a skipped Vercel deploy (11-29) cannot
recur. The operator does every dashboard and DNS step; Claude prepares code and
checks results.

## Facts this plan rests on (checked 2026-11-29)

- Frontend: React 19 + Vite 7 in `frontend/`, plain static files. The only
  Vercel setting in the repo is `frontend/vercel.json`, one rewrite of every
  path to `/index.html`. No Vercel functions, analytics or image features.
- API: `https://baseball-streaks-sq44.onrender.com` (FastAPI, no disk since
  2026-11-29). The frontend falls back to it when `VITE_API_BASE` is unset
  (`frontend/src/shared/getBaseURL.js`).
- CORS: the API allows `https://proppadia.com` and `https://www.proppadia.com`.
  From 2026-11-29 it also allows exact origins listed in the Render setting
  `CORS_EXTRA_ORIGINS` (comma-separated; `backend/app/api_server.py`).
- DNS for proppadia.com is at GoDaddy (nameservers `ns33/ns34.domaincontrol.com`).
  Today: `proppadia.com` A `76.76.21.21` (Vercel); `www` CNAME `proppadia.com`.
  No MX, AAAA or CAA records; one `_dmarc` TXT record (email spoofing policy,
  unrelated to the site, left alone).
- Frontend settings read at build time (copy the values from Vercel, Project ->
  Settings -> Environment Variables, Production): `VITE_API_BASE` (if set),
  `VITE_SUPABASE_URL`, `VITE_SUPABASE_ANON_KEY` and/or
  `VITE_SUPABASE_PUBLISHABLE_KEY`, `VITE_AUTH_REDIRECT_TO`,
  `VITE_AUTH_ENABLE_MAGIC_LINK`, `VITE_AUTH_ENABLE_PASSWORD_LOGIN`,
  `VITE_AUTH_MAGIC_CREATE_USER`, `VITE_AUTH_OAUTH_PROVIDERS`. Never copy a
  `VITE_SUPABASE_SERVICE_ROLE_KEY`; the frontend warns if one is set.

## 1. Allow the test address on the API (before the static site exists)

- [x] Push the commit that adds `CORS_EXTRA_ORIGINS` (it ships with the docs
      commits waiting locally). The API redeploys.
- [x] Check: `/api/health` returns `ok: true`.

## 2. Create the Render static site

Render dashboard -> New -> Static Site -> repository `manogolf/proppadia`.

- [x] Name: `proppadia-web` (gives `https://proppadia-web.onrender.com`; any
      free name works, use it below).
- [x] Branch: `main`. Root Directory: `frontend`.
- [x] Build Command: `npm ci && npm run build`. Publish Directory: `dist`.
- [x] Environment: `NODE_VERSION` = `22` (Vite 7 needs Node 20.19+ or 22.12+),
      plus every `VITE_` setting from Vercel (list above).
- [x] Auto-Deploy: on commit.
- [x] Create, and wait for the first build to pass. If it fails, send Claude the
      build log.
- [x] Redirects/Rewrites: add Source `/*`, Destination `/index.html`, Action
      **Rewrite** (replaces `vercel.json`; real files such as `/assets/*` are
      still served first).

## 3. Test on the onrender address

- [x] On the API (the Web Service `baseball-streaks-sq44`) -> Environment: set
      `CORS_EXTRA_ORIGINS` = `https://proppadia-web.onrender.com` and save (it
      restarts the API).
- [x] Supabase -> Authentication -> URL Configuration -> Redirect URLs: add
      `https://proppadia-web.onrender.com/**` for the test. Leave Site URL as
      `https://proppadia.com`.
- [x] Open the onrender address and check, with Claude reading along if you
      like:
  - home page loads with the MLB and NHL previews filled in (API reachable);
  - the 8rain Station card shows and opens signup with code PDSXZM84;
  - a deep link such as `/nhl` loads directly on refresh (the rewrite works);
  - member sign-in works. If `VITE_AUTH_REDIRECT_TO` is fixed to
    proppadia.com, the sign-in link returns to the Vercel site during this test;
    that is expected and fine.

## 4. Move the domain

- [x] Render static site -> Settings -> Custom Domains: add `proppadia.com` and
      `www.proppadia.com`. Render shows the exact records to set; use those.
      Typically: `proppadia.com` A `216.24.57.1`; `www` CNAME
      `proppadia-web.onrender.com`.
- [x] GoDaddy -> proppadia.com -> DNS: change the `@` A record from
      `76.76.21.21` to Render's value; change the `www` CNAME from
      `proppadia.com` to Render's value. Leave the nameservers alone.
- [x] Back in Render, click Verify on both domains; wait for the certificates
      (minutes to about an hour). Until DNS spreads, some visitors still reach
      Vercel, which keeps serving the same site, so there is no outage.
- [x] Check: `dig +short A proppadia.com` shows Render's IP, the site loads over
      https, and the checks in step 3 pass on proppadia.com.

## 5. Settle the backend build filters (stops docs-only pushes rebuilding the API)

API (Web Service `baseball-streaks-sq44`) -> Settings -> Build & Deploy -> Build Filters.

- [x] Included paths: `backend/**`, `requirements.txt`, `nhl/**`
      (`nhl/site/data` is served by the API).
- [x] Ignored paths: `frontend/**`, `docs/**`.
- [x] Check after the next docs-only push: no API deploy starts. A push that
      changes `backend/` still deploys. Manual deploys always work.

## Progress (2026-11-29)

Steps 1-5 done the same day; proppadia.com resolves to Render (`216.24.57.1`),
www redirects to the apex, certificates issued, sign-in works on Render.
Learned on the way:

- The domains had first been added to the API web service (an old unverified
  pair was also listed there); its targets read `baseball-streaks-sq44...`.
  They were removed there and added to the static site `proppadia-web`.
- GoDaddy cannot hold a CNAME at the apex, so `@` uses Render's A record.
- The apex certificate failed while public DNS caches still held Vercel's
  address and was issued on Render's own retry within the hour.
- Supabase Site URL was `http://localhost:3000` with no proppadia.com redirect
  URLs; set to `https://proppadia.com` with `https://proppadia.com/**` and
  `https://www.proppadia.com/**` allowed.
- Build filters confirmed 2026-11-29: the docs-only push `9594a26d` started no
  API deploy (it stayed on `c7e2c992`, the backend commit pushed just before)
  and no static-site deploy.
- Mixed push confirmed 2026-11-30: `9594a26d..6314dac4` (one `backend/` file plus docs) was pushed and
  the operator reported the API service live; health ok, CORS ok, and the site's page was unchanged (last
  modified 2026-11-29 20:06 UTC), so no static-site deploy. The deployed commit was not read back.

## 6. Clean up (after a few quiet days)

- [x] Remove the test entries: `CORS_EXTRA_ORIGINS` on the API (or leave it
      empty) and the onrender Redirect URL in Supabase.
- [x] Vercel: remove the proppadia.com domains from the project, then turn off
      Git deploys or delete the project.
- [x] Tell Claude, to update `docs/PROJECT_BRIEF.md` (hosting table and
      diagram) and delete `frontend/vercel.json`.

Done 2026-12-04 (operator: dashboard steps "Done"). Checked the same day:
`proppadia.com` resolves to Render (`216.24.57.1`), the site and a deep link
(`/nhl`) return 200, `www` redirects to the apex. `PROJECT_BRIEF.md` and
`As Built Snapshot.md` updated; `frontend/vercel.json` deleted
(`archive/vercel.disabled.json` is the older retired copy).

## Rollback

No longer available: the Vercel domains were removed 2026-12-04. Before that,
the rollback was to point the GoDaddy `@` A record back to `76.76.21.21` and the
`www` CNAME back to `proppadia.com`; Vercel is still serving the site.
