"""
URL discovery via Tavily Search.
Builds query bundles from companies.json query_families — the only source of truth.
No seed URLs. No domain-wide queries. No scraping.
"""

import json
import logging
import os
import re
import time
import urllib.parse
from pathlib import Path

import yaml
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)

CONFIG_DIR = Path(__file__).parent.parent / "config"

FAMILY_TEMPLATES = {
    1: [
        "[COMPANY] Georgia",
        "[COMPANY] [LOCATION]",
        "[COMPANY] Georgia facility",
        "[COMPANY] Georgia operations",
    ],
    2: [
        "[COMPANY] Georgia 2022",
        "[COMPANY] Georgia 2023",
        "[COMPANY] Georgia 2024",
        "[COMPANY] Georgia 2025",
        "[COMPANY] Georgia 2026",
        "[COMPANY] Georgia latest",
        "[COMPANY] Georgia recent",
        "[COMPANY] Georgia current",
    ],
    3: [
        "[COMPANY] Georgia investment",
        "[COMPANY] Georgia jobs created",
        "[COMPANY] Georgia capital expenditure",
        "[COMPANY] Georgia expansion announcement",
        "[COMPANY] Georgia plant capacity",
    ],
    4: [
        "[COMPANY] Georgia supplier",
        "[COMPANY] Georgia OEM customer",
        "[COMPANY] Georgia supply chain",
        "[COMPANY] Kia Georgia",
        "[COMPANY] Hyundai Metaplant",
        "[COMPANY] SK On",
    ],
    5: [
        "[COMPANY] electric vehicle",
        "[COMPANY] EV battery",
        "[COMPANY] battery manufacturing",
        "[COMPANY] lithium ion",
        "[COMPANY] EV supply chain Georgia",
    ],
    6: [
        "[COMPANY] Georgia press release",
        "[COMPANY] Georgia annual report",
        "[COMPANY] Georgia permit",
        "[COMPANY] Georgia SEC filing",
        "[COMPANY] Georgia PDF",
        "[COMPANY] Georgia announcement site:georgia.org",
        "[COMPANY] site:sec.gov",
        "[COMPANY] site:energy.gov",
    ],
    7: [
        "[COMPANY] Georgia economic development",
        "[COMPANY] Georgia GDEcD",
        "[COMPANY] Georgia governor announcement",
        "[COMPANY] Georgia tax incentive",
    ],
    8: [
        "[COMPANY] Georgia news",
        "[COMPANY] Georgia autonews",
        "[COMPANY] Georgia Reuters",
        "[COMPANY] Georgia Bloomberg",
        "[COMPANY] Georgia manufacturing news",
    ],
}

TEMPORAL_FAMILIES = {3, 6, 7, 8}
HIGH_VALUE_FAMILIES = {3, 6, 7, 8}
TEMPORAL_SUFFIXES = ["2022", "2023", "2024", "2025", "2026", "latest", "recent", "current"]

PRIORITY_DOMAINS = {
    "georgia.org", "gov.georgia.gov", "selectgeorgia.com",
    "savannahjda.com", "sec.gov", "energy.gov",
    "permitsearch.gaepd.org", "epd.georgia.gov",
    "gaports.com", "hmgma.com", "kiageorgia.com",
    "skon.co", "hitachiastemo.com", "emobility.uga.edu",
    "autonews.com", "importyeti.com", "marklines.com",
}

_settings = None
_blocklist = None


def _load_settings() -> dict:
    global _settings
    if _settings is None:
        with open(CONFIG_DIR / "settings.yaml") as f:
            _settings = yaml.safe_load(f)
    return _settings


def load_companies() -> list:
    path = CONFIG_DIR / "companies.json"
    with open(path) as f:
        companies = json.load(f)
    return sorted(companies, key=lambda c: (c["priority"], c["company_name"].lower()))


def load_blocklist() -> set:
    global _blocklist
    if _blocklist is None:
        path = CONFIG_DIR / "blocklist.json"
        with open(path) as f:
            _blocklist = set(json.load(f))
    return _blocklist


def is_blocked(url: str) -> bool:
    blocklist = load_blocklist()
    try:
        parsed = urllib.parse.urlparse(url.lower())
        domain = parsed.netloc.replace("www.", "")
        full = domain + parsed.path
        for entry in blocklist:
            if domain == entry or domain.endswith("." + entry) or full.startswith(entry):
                return True
    except Exception:
        pass
    return False


def _expand_template(template: str, company_name: str, location: str) -> str:
    loc = location or company_name
    return template.replace("[COMPANY]", company_name).replace("[LOCATION]", loc)


def build_temporal_variants(base_query: str) -> list:
    variants = [{"query_text": base_query, "temporal_variant": "yearless"}]
    for suffix in TEMPORAL_SUFFIXES:
        variants.append({
            "query_text":       f"{base_query} {suffix}",
            "temporal_variant": suffix,
        })
    return variants


def _normalize_query(q: str) -> str:
    return re.sub(r"\s+", " ", q.strip().lower())


def build_query_bundle(company: dict, tracker=None) -> list:
    """Build the full deduplicated query bundle for a company.

    query_set_hash is computed from the FULL intended bundle BEFORE
    removing run-gap-blocked entries.
    """
    settings = _load_settings()
    max_high  = settings.get("tavily_max_results_high_value_families", 20)
    max_std   = settings.get("tavily_max_results_standard_families", 10)

    company_name = company["company_name"]
    location     = company.get("location") or company_name

    full_bundle = []  # all intended queries before dedup/gap filtering

    for family_id in company.get("query_families", []):
        templates = FAMILY_TEMPLATES.get(family_id, [])
        for template in templates:
            base_query = _expand_template(template, company_name, location)
            max_results = max_high if family_id in HIGH_VALUE_FAMILIES else max_std

            if family_id in TEMPORAL_FAMILIES:
                for variant_dict in build_temporal_variants(base_query):
                    full_bundle.append({
                        "query_text":       variant_dict["query_text"],
                        "family":           family_id,
                        "company_name":     company_name,
                        "temporal_variant": variant_dict["temporal_variant"],
                        "max_results":      max_results,
                    })
            else:
                full_bundle.append({
                    "query_text":       base_query,
                    "family":           family_id,
                    "company_name":     company_name,
                    "temporal_variant": "none",
                    "max_results":      max_results,
                })

    # Compute hash from FULL intended texts + temporal config (before any filtering)
    temporal_config = {"families": sorted(list(TEMPORAL_FAMILIES)), "suffixes": TEMPORAL_SUFFIXES}
    all_query_texts = [q["query_text"] for q in full_bundle]
    if tracker:
        query_set_hash = tracker.compute_query_set_hash(all_query_texts, temporal_config)
    else:
        import hashlib, json as _json
        data = sorted(all_query_texts) + [_json.dumps(temporal_config, sort_keys=True)]
        query_set_hash = hashlib.sha256(_json.dumps(data).encode()).hexdigest()

    # Attach hash to all entries
    for q in full_bundle:
        q["query_set_hash"] = query_set_hash

    # --- Deduplication (AFTER hash computation) ---
    seen_normalized = set()
    deduped = []
    for q in full_bundle:
        norm = _normalize_query(q["query_text"])
        if norm in seen_normalized:
            continue
        seen_normalized.add(norm)
        deduped.append(q)

    # Remove run-gap-blocked queries
    if tracker:
        final_bundle = [
            q for q in deduped
            if not tracker.is_within_run_gap(company_name, q["query_text"])
        ]
    else:
        final_bundle = deduped

    return final_bundle


def search_tavily(query: str, max_results: int) -> list:
    settings = _load_settings()
    api_key = os.getenv("TAVILY_API_KEY", "").strip()

    if not api_key:
        logger.warning("TAVILY_API_KEY is not set — skipping query: %s", query)
        return []

    delay = settings.get("tavily_query_delay", 3.0)

    try:
        from tavily import TavilyClient
        client = TavilyClient(api_key=api_key)
    except Exception as e:
        logger.error("Failed to init TavilyClient: %s", e)
        return []

    backoff = 5
    for attempt in range(4):
        try:
            response = client.search(
                query=query,
                search_depth=settings.get("tavily_search_depth", "basic"),
                max_results=max_results,
                include_answer=False,
                include_raw_content=False,
                include_images=False,
            )
        except Exception as e:
            err_str = str(e).lower()
            if any(kw in err_str for kw in ("rate", "limit", "timeout", "auth", "key", "invalid", "401", "429")):
                logger.warning("Tavily error (attempt %d): %s — backing off %ds", attempt + 1, e, backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)
                continue
            logger.error("Tavily search error: %s", e)
            return []

        # Validate response shape
        if not isinstance(response, dict):
            logger.warning("Tavily returned non-dict response for query: %s", query)
            return []

        results_raw = response.get("results")
        if results_raw is None:
            logger.warning("Tavily response missing 'results' key for query: %s", query)
            return []

        if not isinstance(results_raw, list):
            logger.warning("Tavily 'results' is not a list for query: %s", query)
            return []

        parsed_results = []
        skipped = 0
        for item in results_raw:
            if not isinstance(item, dict):
                skipped += 1
                continue
            url = item.get("url")
            if not url or not isinstance(url, str) or not url.startswith("http"):
                skipped += 1
                continue
            parsed_results.append({
                "url":     url,
                "title":   item.get("title"),
                "snippet": item.get("content") or item.get("snippet"),
                "score":   item.get("score"),
            })

        if skipped:
            logger.debug("Skipped %d malformed Tavily result entries for query: %s", skipped, query)

        logger.debug("Tavily query '%s': %d results (%d skipped)", query, len(parsed_results), skipped)
        time.sleep(delay)
        return parsed_results

    logger.error("Tavily search failed after retries for query: %s", query)
    return []


def score_url_relevance(url: str, title: str = None, snippet: str = None) -> float:
    text_combined = " ".join(filter(None, [url, title or "", snippet or ""])).lower()

    ev_keywords = [
        "electric vehicle", "ev battery", "battery", "lithium", "ev supply chain",
        "electric", "kia", "hyundai", "sk on", "georgia ev",
    ]
    geo_keywords = [
        "georgia", "savannah", "atlanta", "augusta", "columbus",
        "lagrange", "west point", "covington",
    ]
    doc_keywords = [
        "press release", "annual report", "filing", "announcement",
        "permit", "expansion", "investment", "manufacturing",
    ]

    score = 0.0
    for kw in ev_keywords:
        if kw in text_combined:
            score += 0.15
    for kw in geo_keywords:
        if kw in text_combined:
            score += 0.1
    for kw in doc_keywords:
        if kw in text_combined:
            score += 0.05

    try:
        domain = urllib.parse.urlparse(url).netloc.replace("www.", "").lower()
        if domain in PRIORITY_DOMAINS:
            score += 0.3
    except Exception:
        pass

    return min(round(score, 3), 1.0)


def collect_for_company(company: dict, tracker, run_id: str) -> dict:
    """Run all queries for a company, applying temporal yearless-first logic."""
    company_name = company["company_name"]
    query_bundle = build_query_bundle(company, tracker)

    stats = {
        "company_name":    company_name,
        "total_queries":   len(query_bundle),
        "queries_run":     0,
        "queries_skipped": 0,
        "total_urls_seen": 0,
        "new_urls":        0,
        "known_urls":      0,
        "per_query":       [],
    }

    # Group temporal families by base query for yearless-first logic
    # Key: (family, base_template_text) → list of query dicts ordered yearless first
    processed_queries = []
    temporal_base_results = {}  # base_query_key -> new_url_count from yearless

    for q_dict in query_bundle:
        family = q_dict["family"]
        variant = q_dict["temporal_variant"]
        query_text = q_dict["query_text"]

        if family in TEMPORAL_FAMILIES:
            if variant == "yearless":
                # Run yearless first
                results = search_tavily(query_text, q_dict["max_results"])
                new_count, seen_count = _process_results(
                    results, q_dict, tracker, run_id, stats
                )
                tracker.update_query_convergence(
                    company_name, query_text, family, variant,
                    q_dict["query_set_hash"], new_count, run_id
                )
                tracker.update_query_performance(
                    company_name, query_text, family,
                    len(results), new_count, 0.0, 0, 0
                )
                temporal_base_results[query_text] = new_count
                stats["queries_run"] += 1
                processed_queries.append(query_text)
            else:
                # Find the base (yearless) query text for this variant
                # Base query = strip the temporal suffix from the end
                base_key = None
                for suffix in TEMPORAL_SUFFIXES:
                    if query_text.endswith(" " + suffix):
                        base_key = query_text[: -(len(suffix) + 1)]
                        break

                if base_key is None:
                    # Cannot determine base — run unconditionally
                    base_key = query_text

                yearless_new = temporal_base_results.get(base_key)
                if yearless_new is not None and yearless_new == 0:
                    # Skip remaining variants for this base query this run
                    stats["queries_skipped"] += 1
                    tracker.update_query_convergence(
                        company_name, query_text, family, variant,
                        q_dict["query_set_hash"], 0, run_id
                    )
                    continue

                # Run this temporal variant
                results = search_tavily(query_text, q_dict["max_results"])
                new_count, seen_count = _process_results(
                    results, q_dict, tracker, run_id, stats
                )
                tracker.update_query_convergence(
                    company_name, query_text, family, variant,
                    q_dict["query_set_hash"], new_count, run_id
                )
                tracker.update_query_performance(
                    company_name, query_text, family,
                    len(results), new_count, 0.0, 0, 0
                )
                stats["queries_run"] += 1
                processed_queries.append(query_text)
        else:
            # Non-temporal families — run directly
            results = search_tavily(query_text, q_dict["max_results"])
            new_count, seen_count = _process_results(
                results, q_dict, tracker, run_id, stats
            )
            tracker.update_query_convergence(
                company_name, query_text, family, "none",
                q_dict["query_set_hash"], new_count, run_id
            )
            tracker.update_query_performance(
                company_name, query_text, family,
                len(results), new_count, 0.0, 0, 0
            )
            stats["queries_run"] += 1

    return stats


def _process_results(results: list, q_dict: dict, tracker, run_id: str, stats: dict):
    new_count = 0
    seen_count = 0
    company_name = q_dict["company_name"]
    query_text   = q_dict["query_text"]

    for item in results:
        url     = item["url"]
        title   = item.get("title")
        snippet = item.get("snippet")
        score   = item.get("score")

        if is_blocked(url):
            continue

        rel_score = score_url_relevance(url, title, snippet)
        is_new = tracker.add_url(
            url=url,
            query=query_text,
            company=company_name,
            search_title=title,
            search_snippet=snippet,
            search_score=score,
            search_backend="tavily",
        )
        tracker.add_url_company_mapping(url, company_name, query_text)

        if is_new:
            new_count += 1
            stats["new_urls"] += 1
        else:
            seen_count += 1
            stats["known_urls"] += 1

        stats["total_urls_seen"] += 1

        stats["per_query"].append({
            "query_text":  query_text,
            "url":         url,
            "title":       title,
            "snippet":     snippet,
            "search_score": score,
            "relevance_score": rel_score,
            "is_new":      is_new,
            "company_name": company_name,
        })

    return new_count, seen_count
