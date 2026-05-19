"""
Polymarket resolution recipe — FINDINGS.md §4 (Round 1 + Round 2 revision).

Usage:
    outcome, source = read_resolution(gamma_market, clob_market)

Importable by pipeline code that has already fetched both API objects.
"""

import json
from typing import Optional


# NamedTuple-like return without importing typing extras
class Resolution:
    __slots__ = ("outcome", "source")

    def __init__(self, outcome: str, source: str):
        self.outcome = outcome
        self.source = source

    def __repr__(self):
        return f"Resolution(outcome={self.outcome!r}, source={self.source!r})"

    def __iter__(self):
        # Allows tuple-unpacking: outcome, source = read_resolution(...)
        yield self.outcome
        yield self.source


def read_resolution(gamma_market: dict, clob_market: Optional[dict] = None) -> Resolution:
    """
    Determine the resolved outcome of a Polymarket market.

    Priority order (from FINDINGS.md §4, revised in Round 2 §7.5):
      1. CLOB is_50_50_outcome=True  →  "VOID/50-50"   (source: clob_50_50)
      2. CLOB tokens[].winner=True   →  that outcome's label  (source: clob_winner)
      3. CLOB all winner=False (sync-lag) or CLOB unavailable
         → fall through to Gamma outcomePrices
      4. Gamma all(|p - 0.5| < 0.01) →  "VOID/50-50"   (source: gamma_50_50)
      5. Gamma any(p > 0.99)         →  outcomes[i]    (source: gamma_prices)
      6. Nothing conclusive          →  "UNRESOLVED"   (source: unresolved)

    Args:
        gamma_market:  Dict from Gamma /markets/{id} or /markets list.
                       Fields read: "outcomePrices" (JSON string), "outcomes" (JSON string).
        clob_market:   Dict from CLOB /markets/{condition_id}, or None.
                       Pass None when the market is pre-CLOB (FPMM era, 404) or
                       if the CLOB call failed.

    Returns:
        Resolution with:
          .outcome  — str: "Yes" | "No" | <label> | "VOID/50-50" | "UNRESOLVED"
          .source   — str: which signal produced the result (for debugging/logging)

    Notes:
        - Gamma outcomePrices and outcomes are JSON-encoded strings; this function
          parses them internally.
        - The >0.99 threshold in the Gamma path handles both clean "1"/"0" strings
          from modern markets and the near-1 floats from old FPMM markets.
        - For N-token (3+) FPMM markets (pre-2022, Gamma only), the same >0.99
          threshold selects the correct bucket.
        - CLOB winner bits lag Gamma by minutes after a fresh resolution. If CLOB
          shows all winner=False and Gamma says resolved, this function correctly
          falls through to the Gamma path rather than returning "UNRESOLVED".
        - The 50-50 threshold (|p - 0.5| < 0.01) may miss near-void markets whose
          prices settled slightly off 0.5. In that case CLOB is_50_50_outcome=True
          remains the authoritative void signal.
    """

    # --- Step 1-3: CLOB path ---
    if clob_market is not None:
        # Step 1: voided / 50-50
        if clob_market.get("is_50_50_outcome"):
            return Resolution("VOID/50-50", "clob_50_50")

        # Step 2: winner bit is set
        for token in clob_market.get("tokens", []):
            if token.get("winner"):
                return Resolution(token["outcome"], "clob_winner")

        # Step 3: all winner=False (sync-lag or pre-resolution) — fall through

    # --- Steps 4-6: Gamma path ---
    try:
        prices = [float(p) for p in json.loads(gamma_market["outcomePrices"])]
        outcomes = json.loads(gamma_market["outcomes"])
    except (KeyError, TypeError, json.JSONDecodeError, ValueError):
        return Resolution("UNRESOLVED", "unresolved")

    if not prices or not outcomes:
        return Resolution("UNRESOLVED", "unresolved")

    # Step 4: voided / 50-50 (all prices within 0.01 of 0.5)
    if all(abs(p - 0.5) < 0.01 for p in prices):
        return Resolution("VOID/50-50", "gamma_50_50")

    # Step 5: clear winner (threshold covers "1" strings and near-1 FPMM floats)
    for i, p in enumerate(prices):
        if p > 0.99 and i < len(outcomes):
            return Resolution(outcomes[i], "gamma_prices")

    # Step 6: nothing conclusive
    return Resolution("UNRESOLVED", "unresolved")
