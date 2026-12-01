"""Conservative name checks tied to a security code and a captured source.

Only typography is normalized without another source. ETF full/short names
must come from the requested fund's basic-information table, never search
snippets, model assertions, substring matches or another fund's page.
Identity evidence says nothing about a fund's investment merit or liquidity.
"""
from __future__ import annotations

import base64
from datetime import datetime
import hashlib
import re
import unicodedata
from urllib.parse import urlparse

from ..domain.portfolio.instruments import is_etf_ticker


VERSION = "source_bound_security_identity_v1"
MAX_PROFILE_BYTES = 512_000


def normalized_security_name(value: str) -> str:
    return "".join(unicodedata.normalize("NFKC", str(value or "")).split())


def _instant(value: str) -> datetime:
    result = datetime.fromisoformat(value)
    if result.tzinfo is None:
        raise ValueError("identity capture requires an explicit timezone")
    return result


def parse_fund_identity(body: bytes, receipt: dict, *, ticker: str,
                        now: datetime) -> dict:
    from bs4 import BeautifulSoup

    if not is_etf_ticker(ticker) or receipt.get("status") != 200:
        raise ValueError("not a successful ETF identity response")
    url = urlparse(receipt["url"])
    if (url.scheme != "https" or url.netloc != "fundf10.eastmoney.com"
            or url.path != f"/jbgk_{ticker}.html" or url.query or url.fragment):
        raise ValueError("identity source/code mismatch")
    captured = _instant(receipt["captured_at"])
    requested = _instant(receipt["requested_at"])
    if not requested <= captured <= now or (now - captured).total_seconds() > 3600:
        raise ValueError("future, stale or unordered identity capture")
    if len(body) > MAX_PROFILE_BYTES or hashlib.sha256(body).hexdigest() != receipt["sha256"]:
        raise ValueError("identity body size/hash mismatch")

    candidates = []
    soup = BeautifulSoup(body, "html.parser")
    for table in soup.select("table.info"):
        fields = {}
        for label in table.find_all("th"):
            cell = label.find_next_sibling("td")
            if cell is None:
                continue
            key = label.get_text("", strip=True)
            # Some provider pages nest the next th/td in the preceding td.
            value = "".join(str(x) if isinstance(x, str) else x.get_text("", strip=True)
                            for x in cell.contents if getattr(x, "name", None) not in {"th", "td"}).strip()
            if key in fields and fields[key] != value:
                raise ValueError("ambiguous identity field")
            fields[key] = value
        if "基金代码" in fields:
            candidates.append(fields)
    if len(candidates) != 1:
        raise ValueError("unique fund identity table missing")
    fields = candidates[0]
    if not re.fullmatch(re.escape(ticker) + r"(?:（主代码）|\(主代码\))?",
                        fields["基金代码"]):
        raise ValueError("fund table identifies a different security")
    full = normalized_security_name(fields.get("基金全称", ""))
    short = normalized_security_name(fields.get("基金简称", ""))
    if not full or not short or "交易型开放式" not in full:
        raise ValueError("ETF full/short names missing")
    aliases = {full, short}
    # Expand only a legal product suffix; preserve every index/theme token.
    abbreviated = re.sub(r"交易型开放式指数(?:发起式)?证券投资基金$", "ETF", full)
    if abbreviated != full:
        aliases.add(abbreviated)
    # Both manager and short name are explicit fields on the same code's page.
    # E.g. 消费ETF华夏 + 华夏基金 -> 华夏消费ETF, never generic 消费ETF.
    manager = normalized_security_name(fields.get("基金管理人", ""))
    if manager.endswith("基金"):
        brand = manager[:-2]
        if brand and short.endswith("ETF" + brand):
            aliases.add(brand + short[:-len(brand)])
    return dict(version=VERSION, ticker=ticker, fields=fields,
                aliases=sorted(aliases), receipt=dict(receipt),
                raw_body_base64=base64.b64encode(body).decode("ascii"),
                source_kind="secondary_fund_identity_only",
                publication_time=None, investment_evidence=False)


async def fetch_fund_identity(ticker: str) -> dict:
    """One bounded request; caller owns the per-screen request budget."""
    import httpx
    if not is_etf_ticker(ticker):
        raise ValueError("fund lookup cannot resolve a stock rename")
    url = f"https://fundf10.eastmoney.com/jbgk_{ticker}.html"
    receipt = dict(url=url, requested_at=datetime.now().astimezone().isoformat())
    async with httpx.AsyncClient(timeout=8, follow_redirects=False) as client:
        async with client.stream("GET", url) as response:
            response.raise_for_status()
            body = bytearray()
            async for part in response.aiter_bytes():
                body.extend(part)
                if len(body) > MAX_PROFILE_BYTES:
                    raise ValueError("identity response exceeds byte budget")
            receipt.update(status=response.status_code, url=str(response.url),
                           captured_at=datetime.now().astimezone().isoformat(),
                           sha256=hashlib.sha256(body).hexdigest())
    return parse_fund_identity(bytes(body), receipt, ticker=ticker,
                              now=datetime.now().astimezone())


_STOCK_STATUS_MARKER = re.compile(r"^(?:XD|XR|DR)|-(?:UW|WD|U|W)$")
_INDEX_PROVIDER_PREFIX = re.compile(r"^(?:中证全指|上证|中证|国证|深证)")


def _etf_short_core(fields: dict) -> tuple[str, set[str]] | None:
    """Theme part of the fund's own short name, plus manager labels to strip."""
    short = normalized_security_name(fields.get("基金简称", ""))
    position = short.rfind("ETF")
    if position <= 0:
        return None
    brands = {short[position + 3:]}
    manager = normalized_security_name(fields.get("基金管理人", ""))
    if manager.endswith("基金"):
        brands.add(manager[:-2])
    brands.discard("")
    return _INDEX_PROVIDER_PREFIX.sub("", short[:position + 3]), brands


def _claimed_etf_core(claimed: str, brands: set[str]) -> str:
    for brand in sorted(brands, key=len, reverse=True):
        if claimed.startswith(brand):
            claimed = claimed[len(brand):]
            break
        if claimed.endswith(brand):
            claimed = claimed[:-len(brand)]
            break
    return _INDEX_PROVIDER_PREFIX.sub("", claimed)


def check_security_identity(ticker: str, claimed_name: str, quote: dict,
                            profile: dict | None = None, *, now: datetime | None = None) -> dict:
    claimed = normalized_security_name(claimed_name)
    provider = normalized_security_name(quote.get("name", ""))
    result = dict(version=VERSION, ticker=ticker, claimed_name=claimed_name,
                  provider_name=quote.get("name", ""), matches=False,
                  mode="name_mismatch")
    if quote.get("ticker") != ticker:
        return {**result, "mode": "quote_ticker_mismatch"}
    if not claimed or not provider:
        return {**result, "mode": "name_missing"}
    if claimed == provider:
        return {**result, "matches": True, "mode": "normalized_name"}
    if not is_etf_ticker(ticker) and _STOCK_STATUS_MARKER.sub("", provider) == claimed:
        return {**result, "matches": True, "mode": "stock_status_marker"}
    if profile is not None and is_etf_ticker(ticker):
        # Recheck original bytes, source and time instead of trusting a caller's
        # alias list or a model-supplied verification flag.
        verified = parse_fund_identity(base64.b64decode(profile["raw_body_base64"], validate=True),
            profile["receipt"], ticker=ticker, now=now or datetime.now().astimezone())
        if claimed in verified["aliases"]:
            return {**result, "matches": True, "mode": "captured_fund_name",
                    "profile": verified}
        # The code is the identity; a name that keeps this fund's exact theme
        # and drops only its manager label or index-provider prefix agrees with it.
        core = _etf_short_core(verified["fields"])
        if core and claimed.endswith("ETF") and _claimed_etf_core(claimed, core[1]) == core[0]:
            return {**result, "matches": True, "mode": "captured_fund_short_core",
                    "profile": verified}
    return result
