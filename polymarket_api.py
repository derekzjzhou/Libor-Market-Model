"""Polymarket economics & geopolitics bet fetcher.

A thin, dependency-free client over Polymarket's public Gamma REST API
(https://gamma-api.polymarket.com). Pulls every market that is tagged
under an economics- or geopolitics-related topic, deduplicates across
tags, and exposes the result as a list of normalized dicts.

Usage (library):
    from polymarket_api import PolymarketClient, fetch_econ_geo_bets
    bets = fetch_econ_geo_bets(active_only=True)

Usage (CLI):
    python polymarket_api.py --active --format json  > bets.json
    python polymarket_api.py --active --format csv   > bets.csv
    python polymarket_api.py --topic economics       > econ.json
    python polymarket_api.py --list-tags             # inspect tag slugs

The Gamma API is public and requires no auth. Endpoints used:
    GET /tags     -> list of tag objects {id, label, slug, ...}
    GET /markets  -> list of market objects, filterable by tag_id/tag_slug
    GET /events   -> list of event objects (a bundle of related markets)
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Iterable, Iterator


GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
DEFAULT_PAGE_SIZE = 500   # Gamma caps most list endpoints at 500 per page
DEFAULT_TIMEOUT = 30.0
USER_AGENT = "libor-market-model/polymarket-api (+https://polymarket.com)"

# Seed slugs/labels we consider "economics" and "geopolitics". The client
# resolves these against /tags at runtime, so misses here just mean the
# tag is skipped — it will not raise. Users can extend via the CLI.
ECONOMICS_TAG_SEEDS: tuple[str, ...] = (
    "economy", "economics", "economic-policy",
    "inflation", "cpi", "ppi", "pce",
    "fed", "federal-reserve", "interest-rates", "rate-cut", "rate-hike",
    "recession", "gdp", "jobs", "unemployment", "nonfarm-payrolls",
    "markets", "stock-market", "sp500", "nasdaq", "dow",
    "crypto", "bitcoin", "ethereum",
    "oil", "commodities", "gold",
    "trade", "tariffs", "supply-chain",
    "housing", "mortgage-rates",
)

GEOPOLITICS_TAG_SEEDS: tuple[str, ...] = (
    "geopolitics", "world", "foreign-policy",
    "war", "conflict", "military",
    "russia", "ukraine", "russia-ukraine",
    "israel", "palestine", "gaza", "middle-east", "iran",
    "china", "taiwan", "north-korea",
    "nato", "united-nations", "eu", "european-union",
    "sanctions", "nuclear",
    "elections", "global-elections",
)


# --------------------------------------------------------------------------- #
# Low-level HTTP
# --------------------------------------------------------------------------- #

class PolymarketAPIError(RuntimeError):
    """Raised when the Gamma API returns an unrecoverable error."""


def _http_get_json(
    url: str,
    params: dict[str, Any] | None = None,
    *,
    timeout: float = DEFAULT_TIMEOUT,
    max_retries: int = 4,
) -> Any:
    if params:
        # Gamma accepts repeated keys for list-valued params (e.g. tag_id=1&tag_id=2).
        flat: list[tuple[str, str]] = []
        for k, v in params.items():
            if v is None:
                continue
            if isinstance(v, (list, tuple, set)):
                for item in v:
                    flat.append((k, str(item)))
            elif isinstance(v, bool):
                flat.append((k, "true" if v else "false"))
            else:
                flat.append((k, str(v)))
        url = f"{url}?{urllib.parse.urlencode(flat)}"

    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT,
                                               "Accept": "application/json"})
    backoff = 1.0
    for attempt in range(max_retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            # Retry on 429 and 5xx; fail fast on 4xx client errors.
            if e.code != 429 and e.code < 500:
                raise PolymarketAPIError(f"HTTP {e.code} for {url}: {e.reason}") from e
            if attempt == max_retries:
                raise PolymarketAPIError(f"HTTP {e.code} for {url} after {attempt} retries") from e
        except (urllib.error.URLError, TimeoutError) as e:
            if attempt == max_retries:
                raise PolymarketAPIError(f"network error for {url}: {e}") from e
        time.sleep(backoff)
        backoff *= 2


# --------------------------------------------------------------------------- #
# Client
# --------------------------------------------------------------------------- #

@dataclass
class PolymarketClient:
    """Minimal wrapper around the Gamma markets API."""

    base_url: str = GAMMA_BASE_URL
    timeout: float = DEFAULT_TIMEOUT
    page_size: int = DEFAULT_PAGE_SIZE
    _tags_cache: list[dict[str, Any]] | None = field(default=None, repr=False)

    # ---- tags ---- #

    def get_tags(self, *, refresh: bool = False) -> list[dict[str, Any]]:
        """Return every tag on Gamma. Cached for the life of the client."""
        if self._tags_cache is not None and not refresh:
            return self._tags_cache
        out: list[dict[str, Any]] = []
        for page in self._paginate("/tags", {}):
            out.extend(page)
        self._tags_cache = out
        return out

    def resolve_tags(self, slugs_or_labels: Iterable[str]) -> list[dict[str, Any]]:
        """Match seed slugs/labels against /tags (case-insensitive, slug-aware)."""
        wanted = {s.strip().lower().replace("_", "-") for s in slugs_or_labels if s}
        if not wanted:
            return []
        matched: list[dict[str, Any]] = []
        seen_ids: set[Any] = set()
        for tag in self.get_tags():
            slug = (tag.get("slug") or "").lower()
            label = (tag.get("label") or "").lower().replace(" ", "-")
            if (slug in wanted or label in wanted) and tag.get("id") not in seen_ids:
                matched.append(tag)
                seen_ids.add(tag.get("id"))
        return matched

    # ---- markets ---- #

    def get_markets(
        self,
        *,
        tag_id: int | str | None = None,
        tag_slug: str | None = None,
        active: bool | None = None,
        closed: bool | None = None,
        archived: bool | None = None,
        related_tags: bool = True,
        order: str | None = "volume",
        ascending: bool = False,
        extra: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch every market matching the filters (paginating to exhaustion)."""
        params: dict[str, Any] = {
            "tag_id": tag_id,
            "tag_slug": tag_slug,
            "active": active,
            "closed": closed,
            "archived": archived,
            "related_tags": related_tags if (tag_id or tag_slug) else None,
            "order": order,
            "ascending": ascending,
        }
        if extra:
            params.update(extra)
        out: list[dict[str, Any]] = []
        for page in self._paginate("/markets", params):
            out.extend(page)
        return out

    def get_events(
        self,
        *,
        tag_id: int | str | None = None,
        tag_slug: str | None = None,
        active: bool | None = None,
        closed: bool | None = None,
        archived: bool | None = None,
        related_tags: bool = True,
    ) -> list[dict[str, Any]]:
        params = {
            "tag_id": tag_id,
            "tag_slug": tag_slug,
            "active": active,
            "closed": closed,
            "archived": archived,
            "related_tags": related_tags if (tag_id or tag_slug) else None,
        }
        out: list[dict[str, Any]] = []
        for page in self._paginate("/events", params):
            out.extend(page)
        return out

    # ---- internals ---- #

    def _paginate(self, path: str, params: dict[str, Any]) -> Iterator[list[dict[str, Any]]]:
        offset = 0
        while True:
            page_params = {**params, "limit": self.page_size, "offset": offset}
            data = _http_get_json(f"{self.base_url}{path}", page_params, timeout=self.timeout)
            # Gamma returns a bare list for list endpoints.
            if not isinstance(data, list):
                # Some deployments wrap in {"data": [...]}; tolerate both.
                data = data.get("data", []) if isinstance(data, dict) else []
            if not data:
                return
            yield data
            if len(data) < self.page_size:
                return
            offset += self.page_size


# --------------------------------------------------------------------------- #
# Normalization + topic fetch
# --------------------------------------------------------------------------- #

def normalize_market(m: dict[str, Any]) -> dict[str, Any]:
    """Project a Gamma market to the subset of fields relevant to a "bet"."""
    def _jload(v: Any) -> Any:
        if isinstance(v, str):
            try:
                return json.loads(v)
            except json.JSONDecodeError:
                return v
        return v

    tags = m.get("tags") or []
    tag_labels = [t.get("label") for t in tags if isinstance(t, dict) and t.get("label")]

    return {
        "id": m.get("id"),
        "question": m.get("question"),
        "slug": m.get("slug"),
        "description": m.get("description"),
        "condition_id": m.get("conditionId"),
        "active": m.get("active"),
        "closed": m.get("closed"),
        "archived": m.get("archived"),
        "start_date": m.get("startDate"),
        "end_date": m.get("endDate"),
        "volume": _as_float(m.get("volumeNum") or m.get("volume")),
        "liquidity": _as_float(m.get("liquidityNum") or m.get("liquidity")),
        "outcomes": _jload(m.get("outcomes")),
        "outcome_prices": _jload(m.get("outcomePrices")),
        "tags": tag_labels,
        "url": f"https://polymarket.com/market/{m['slug']}" if m.get("slug") else None,
    }


def _as_float(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def fetch_econ_geo_bets(
    *,
    active_only: bool = True,
    include_closed: bool = False,
    topics: Iterable[str] = ("economics", "geopolitics"),
    extra_tag_seeds: Iterable[str] = (),
    client: PolymarketClient | None = None,
) -> list[dict[str, Any]]:
    """Pull every economics/geopolitics bet, deduplicated across tags."""
    client = client or PolymarketClient()

    seeds: list[str] = []
    topics = {t.lower() for t in topics}
    if "economics" in topics:
        seeds.extend(ECONOMICS_TAG_SEEDS)
    if "geopolitics" in topics:
        seeds.extend(GEOPOLITICS_TAG_SEEDS)
    seeds.extend(extra_tag_seeds)

    tags = client.resolve_tags(seeds)
    if not tags:
        raise PolymarketAPIError(
            "No matching tags found on Gamma for seeds: " + ", ".join(seeds)
        )

    seen: dict[Any, dict[str, Any]] = {}
    for tag in tags:
        markets = client.get_markets(
            tag_id=tag.get("id"),
            active=True if active_only else None,
            closed=False if not include_closed else None,
            archived=False,
        )
        for m in markets:
            key = m.get("id") or m.get("conditionId") or m.get("slug")
            if key is None or key in seen:
                continue
            seen[key] = m

    return [normalize_market(m) for m in seen.values()]


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def _write_csv(rows: list[dict[str, Any]], stream) -> None:
    if not rows:
        return
    # Flatten list-valued columns for CSV.
    fieldnames = list(rows[0].keys())
    writer = csv.DictWriter(stream, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    for r in rows:
        flat = {
            k: (json.dumps(v, ensure_ascii=False) if isinstance(v, (list, dict)) else v)
            for k, v in r.items()
        }
        writer.writerow(flat)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--topic", action="append", choices=["economics", "geopolitics"],
                   help="Restrict to one topic; repeatable. Default: both.")
    p.add_argument("--active", action="store_true",
                   help="Only markets currently accepting bets.")
    p.add_argument("--include-closed", action="store_true",
                   help="Include already-resolved markets.")
    p.add_argument("--extra-tag", action="append", default=[],
                   help="Additional tag slug/label to include; repeatable.")
    p.add_argument("--format", choices=["json", "csv", "ndjson"], default="json")
    p.add_argument("--list-tags", action="store_true",
                   help="Print all Gamma tags (id, slug, label) and exit.")
    p.add_argument("--base-url", default=GAMMA_BASE_URL)
    args = p.parse_args(argv)

    client = PolymarketClient(base_url=args.base_url)

    if args.list_tags:
        for t in client.get_tags():
            print(f"{t.get('id')}\t{t.get('slug')}\t{t.get('label')}")
        return 0

    topics = tuple(args.topic) if args.topic else ("economics", "geopolitics")
    bets = fetch_econ_geo_bets(
        active_only=args.active,
        include_closed=args.include_closed,
        topics=topics,
        extra_tag_seeds=args.extra_tag,
        client=client,
    )

    if args.format == "json":
        json.dump(bets, sys.stdout, ensure_ascii=False, indent=2, default=str)
        sys.stdout.write("\n")
    elif args.format == "ndjson":
        for b in bets:
            sys.stdout.write(json.dumps(b, ensure_ascii=False, default=str) + "\n")
    else:
        _write_csv(bets, sys.stdout)

    print(f"# {len(bets)} markets", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
