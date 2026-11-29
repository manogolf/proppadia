import React, { useState } from "react";

// 8rain Station referral ad (operator 2026-11-29). The station's signup page reads
// `ref` (or `code`) into its "Referral code" field, so the code is applied on arrival.
export const STATION_REFERRAL_CODE = "PDSXZM84";
export const STATION_REFERRAL_URL =
  `https://app.8rainstation.com/signup?plan=standard_monthly&ref=${STATION_REFERRAL_CODE}`;
// The station's own logo graphic, loaded from its site (hidden if it fails to load).
const STATION_LOGO_URL = "https://8rainstation.com/og-image.png";

export default function StationReferralCard() {
  const [logoOk, setLogoOk] = useState(true);
  return (
    <a
      href={STATION_REFERRAL_URL}
      target="_blank"
      rel="sponsored noopener"
      className="pp-card group flex flex-col sm:flex-row items-stretch overflow-hidden transition-shadow hover:shadow-lg"
      aria-label="Try 8rain Station free for 7 days (referral link)"
    >
      {logoOk ? (
        <div className="sm:w-48 shrink-0 bg-[#3a3a3a] flex items-center justify-center">
          <img
            src={STATION_LOGO_URL}
            alt="8rain Station"
            loading="lazy"
            className="h-28 sm:h-full w-auto object-contain"
            onError={() => setLogoOk(false)}
          />
        </div>
      ) : null}
      <div className="flex-1 p-5 flex flex-col sm:flex-row sm:items-center gap-4 justify-between">
        <div>
          <span className="text-[11px] font-semibold uppercase tracking-[0.08em] text-slate-500">
            Partner tool
          </span>
          <div className="mt-1 text-lg font-semibold text-slate-900">
            Find +EV plays with 8rain Station
          </div>
          <p className="mt-1 text-sm text-slate-600 leading-6">
            100+ sportsbooks, predictive models and portfolio tools in one search.
            7-day free trial.
          </p>
          <p className="mt-1 text-[11px] text-slate-500">
            Referral code {STATION_REFERRAL_CODE} is applied at signup. Referral link: we may
            receive a credit if you join.
          </p>
        </div>
        <span className="pp-btn pp-btn-primary pp-btn-md whitespace-nowrap text-center group-hover:opacity-90">
          Start free trial
        </span>
      </div>
    </a>
  );
}
