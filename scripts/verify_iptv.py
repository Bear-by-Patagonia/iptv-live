#!/usr/bin/env python3
"""
Incremental international IPTV M3U verifier & metadata enricher.
- Starts from sources/base.m3u + sources/catalog.channels.json.gz
- Syncs new entries from iptv-org/iptv/index.m3u and metadata from iptv-org/api/channels.json (with ETag).
- Checks BATCH_SIZE (default 1500) streams per run concurrently with aiohttp.
- Classifies streams into: online, geo_blocked, dead, pending.
- Outputs versioned public playlists: playlist.m3u, playlist-geo.m3u, library.json, version.json.
"""

import asyncio
import gzip
import hashlib
import json
import os
import re
import ssl
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import aiohttp

ROOT = Path(__file__).resolve().parent.parent
BASE_M3U = ROOT / "sources" / "base.m3u"
BASE_CATALOG_GZ = ROOT / "sources" / "catalog.channels.json.gz"
STATE_FILE = ROOT / "state.json.gz"
VERSION_FILE = ROOT / "version.json"
PLAYLIST_ONLINE_FILE = ROOT / "playlist.m3u"
PLAYLIST_GEO_FILE = ROOT / "playlist-geo.m3u"
LIBRARY_JSON_FILE = ROOT / "library.json"
FACETS_JSON_FILE = ROOT / "facets.json"

IPTV_ORG_URL = "https://iptv-org.github.io/iptv/index.m3u"
IPTV_ORG_CHANNELS_API = "https://iptv-org.github.io/api/channels.json"

BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "1500"))
CONCURRENCY = int(os.environ.get("CONCURRENCY", "60"))
REQUEST_TIMEOUT = float(os.environ.get("REQUEST_TIMEOUT", "4.5"))
MAX_FAILS_BEFORE_DEAD = 3
DEAD_RECHECK_DAYS = 7
DEAD_PRUNE_DAYS = 30

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

ATTR_RE = re.compile(r'([a-zA-Z0-9_-]+)="([^"]*)"')
COUNTRY_NAME_SUFFIX_RE = re.compile(r'\|\s*([A-Z]{2})\s*$')
TVG_ID_COUNTRY_RE = re.compile(r'\.([a-z]{2})(?:@|$)', re.IGNORECASE)
QUALITY_NAME_RE = re.compile(r'\b(2160p|4K|1080p|720p|576p|480p|360p|240p)\b', re.IGNORECASE)
QUALITY_ID_RE = re.compile(r'@(4K|UHD|FHD|HD|SD)\b', re.IGNORECASE)

COUNTRY_DEFAULT_LANG = {
    "AR": "es", "BO": "es", "CL": "es", "CO": "es", "CR": "es", "CU": "es",
    "DO": "es", "EC": "es", "ES": "es", "GT": "es", "HN": "es", "MX": "es",
    "NI": "es", "PA": "es", "PE": "es", "PR": "es", "PY": "es", "SV": "es",
    "UY": "es", "VE": "es",
    "BR": "pt", "PT": "pt", "AO": "pt", "MZ": "pt",
    "US": "en", "GB": "en", "UK": "en", "CA": "en", "AU": "en", "NZ": "en",
    "IE": "en", "ZA": "en", "IN": "en", "SG": "en", "PH": "en", "NG": "en",
    "FR": "fr", "BE": "fr", "CH": "fr",
    "DE": "de", "AT": "de",
    "IT": "it",
    "NL": "nl",
    "RU": "ru", "BY": "ru", "KZ": "ru",
    "UA": "uk",
    "PL": "pl",
    "TR": "tr",
    "JP": "ja",
    "KR": "ko",
    "CN": "zh", "TW": "zh", "HK": "zh",
    "SA": "ar", "AE": "ar", "EG": "ar", "QA": "ar", "MA": "ar", "LB": "ar",
    "IL": "he",
    "GR": "el",
    "SE": "sv", "NO": "no", "DK": "da", "FI": "fi",
    "RO": "ro", "HU": "hu", "CZ": "cs", "BG": "bg", "RS": "sr", "HR": "hr",
    "ID": "id", "TH": "th", "VN": "vi", "MY": "ms", "IR": "fa", "PK": "ur",
}

LANG_NAME_TO_CODE = {
    "spanish": "es", "español": "es", "espanol": "es",
    "english": "en", "inglés": "en", "ingles": "en",
    "portuguese": "pt", "portugués": "pt", "portugues": "pt",
    "french": "fr", "francés": "fr", "frances": "fr",
    "german": "de", "alemán": "de",
    "italian": "it", "italiano": "it",
    "russian": "ru", "japanese": "ja", "korean": "ko", "chinese": "zh",
    "arabic": "ar", "dutch": "nl", "turkish": "tr", "polish": "pl",
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(dt: Optional[datetime] = None) -> str:
    return (dt or utc_now()).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None


def url_id(url: str) -> str:
    return hashlib.sha1(url.encode("utf-8", errors="ignore")).hexdigest()[:16]


def normalize_lang(val: str) -> str:
    v = (val or "").strip().lower()
    if not v:
        return ""
    if len(v) == 2:
        return v
    return LANG_NAME_TO_CODE.get(v, v)


def parse_extinf_line(line: str) -> Tuple[Dict[str, str], str]:
    """Parse #EXTINF:-1 attr="val",Channel Name safely (commas inside quotes allowed)."""
    attrs: Dict[str, str] = {}
    in_quotes = False
    comma_idx = -1
    for i, ch in enumerate(line):
        if ch == '"':
            in_quotes = not in_quotes
        elif ch == "," and not in_quotes:
            comma_idx = i
            break
    if comma_idx != -1:
        meta_part = line[:comma_idx]
        title = line[comma_idx + 1 :].strip()
    else:
        meta_part = line
        title = ""

    for k, v in ATTR_RE.findall(meta_part):
        attrs[k.lower()] = v.strip()

    if not title:
        title = attrs.get("tvg-name") or attrs.get("tvg-id") or "Unknown"
    return attrs, title


def parse_m3u_text(text: str, source_tag: str) -> List[Dict]:
    entries: List[Dict] = []
    pending_attrs: Dict[str, str] = {}
    pending_title: str = ""
    pending_extgrp: str = ""

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#EXTINF:"):
            pending_attrs, pending_title = parse_extinf_line(line)
            continue
        if line.startswith("#EXTGRP:"):
            pending_extgrp = line[8:].strip()
            continue
        if line.startswith("#"):
            continue
        if line.startswith("http://") or line.startswith("https://"):
            group = pending_attrs.get("group-title") or pending_extgrp or ""
            entries.append(
                {
                    "url": line,
                    "name": pending_title or pending_attrs.get("tvg-name") or "Channel",
                    "tvg_id": pending_attrs.get("tvg-id", ""),
                    "logo": pending_attrs.get("tvg-logo", ""),
                    "group": group,
                    "country": pending_attrs.get("tvg-country", ""),
                    "language": normalize_lang(pending_attrs.get("tvg-language", "")),
                    "x_source": pending_attrs.get("x-source", ""),
                    "source": source_tag,
                }
            )
            pending_attrs = {}
            pending_title = ""
            pending_extgrp = ""
    return entries


def load_base_catalog() -> Dict[str, Dict]:
    """Load ves catalog.channels.json.gz indexed by raw_url & canonical_url."""
    by_url: Dict[str, Dict] = {}
    if not BASE_CATALOG_GZ.exists():
        return by_url
    try:
        with gzip.open(BASE_CATALOG_GZ, "rt", encoding="utf-8") as f:
            data = json.load(f)
        items = data.get("channels", data) if isinstance(data, dict) else data
        for item in items:
            meta = {
                "country": (item.get("country") or "").strip().upper(),
                "language": normalize_lang(item.get("language") or ""),
                "topics": [str(t).strip().lower() for t in (item.get("topics") or []) if t],
            }
            for k in ("raw_url", "canonical_url"):
                u = (item.get(k) or "").strip()
                if u:
                    by_url[u] = meta
        print(f"[meta] loaded {len(by_url)} URL entries from catalog.channels.json.gz")
    except Exception as e:
        print(f"[meta] catalog load error: {e}")
    return by_url


def load_state() -> Dict:
    if STATE_FILE.exists():
        with gzip.open(STATE_FILE, "rt", encoding="utf-8") as f:
            return json.load(f)
    return {
        "meta": {
            "iptv_org_etag": None,
            "iptv_org_last_sync": None,
            "iptv_org_api_etag": None,
        },
        "channels": {},
    }


def save_state(state: Dict) -> None:
    with gzip.open(STATE_FILE, "wt", encoding="utf-8", compresslevel=6) as f:
        json.dump(state, f, ensure_ascii=False, separators=(",", ":"))


async def fetch_with_etag(url: str, etag: Optional[str], label: str) -> Tuple[Optional[str], Optional[str]]:
    headers = {"User-Agent": USER_AGENT}
    if etag:
        headers["If-None-Match"] = etag
    timeout = aiohttp.ClientTimeout(total=45)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        try:
            async with session.get(url, headers=headers) as resp:
                if resp.status == 304:
                    print(f"[sync] {label} unchanged (304 Not Modified)")
                    return None, etag
                if resp.status == 200:
                    text = await resp.text(errors="ignore")
                    new_etag = resp.headers.get("ETag") or etag
                    print(f"[sync] {label} downloaded ({len(text)} bytes)")
                    return text, new_etag
                print(f"[sync] {label} HTTP {resp.status}")
        except Exception as e:
            print(f"[sync] {label} fetch error: {e}")
    return None, etag


def merge_sources(state: Dict, entries: List[Dict], active_urls: set) -> int:
    channels = state["channels"]
    added = 0
    for item in entries:
        url = item["url"]
        active_urls.add(url)
        cid = url_id(url)
        if cid not in channels:
            channels[cid] = {
                "id": cid,
                "url": url,
                "name": item["name"],
                "tvg_id": item["tvg_id"],
                "logo": item["logo"],
                "group": item["group"],
                "country": item["country"],
                "language": item["language"],
                "topics": [],
                "x_source": item.get("x_source", ""),
                "source": item["source"],
                "status": "pending",
                "fail_count": 0,
                "http_code": None,
                "last_checked_at": None,
                "last_ok_at": None,
            }
            added += 1
        else:
            existing = channels[cid]
            for field in ("logo", "group", "country", "language", "tvg_id", "x_source"):
                if not existing.get(field) and item.get(field):
                    existing[field] = item[field]
            if item["source"] == "base" and existing.get("source") != "base":
                existing["source"] = "base"
    return added


def enrich_metadata(
    channels: Dict[str, Dict],
    base_catalog: Dict[str, Dict],
    org_api_by_id: Dict[str, Dict],
) -> None:
    """Enrich country, language, topics and group across all channels."""
    for ch in channels.values():
        url = ch.get("url", "")
        tvg_id = (ch.get("tvg_id") or "").strip()
        base_id = tvg_id.split("@")[0].strip() if tvg_id else ""

        topics = list(ch.get("topics") or [])

        # 1. From ves catalog.channels.json.gz
        cat_meta = base_catalog.get(url)
        if cat_meta:
            if not ch.get("country") and cat_meta["country"]:
                ch["country"] = cat_meta["country"]
            if not ch.get("language") and cat_meta["language"]:
                ch["language"] = cat_meta["language"]
            for t in cat_meta["topics"]:
                if t not in topics:
                    topics.append(t)

        # 2. From iptv-org/api/channels.json
        api_meta = org_api_by_id.get(base_id) if base_id else None
        if api_meta:
            if not ch.get("country") and api_meta.get("country"):
                ch["country"] = api_meta["country"]
            if api_meta.get("network") and not ch.get("network"):
                ch["network"] = str(api_meta["network"]).strip()
            if "is_nsfw" in api_meta:
                ch["is_nsfw"] = bool(api_meta["is_nsfw"])
            if api_meta.get("alt_names") and not ch.get("alt_names"):
                ch["alt_names"] = [str(a).strip() for a in api_meta["alt_names"][:5] if a]
            for t in api_meta.get("categories") or []:
                tl = str(t).strip().lower()
                if tl and tl not in topics:
                    topics.append(tl)

        # 3. Heuristic fallbacks for country
        if not ch.get("country"):
            m_id = TVG_ID_COUNTRY_RE.search(tvg_id)
            if m_id:
                ch["country"] = m_id.group(1).upper()
            else:
                m_name = COUNTRY_NAME_SUFFIX_RE.search(ch.get("name", ""))
                if m_name:
                    ch["country"] = m_name.group(1).upper()

        if ch.get("country"):
            ch["country"] = ch["country"].strip().upper()

        # 4. Topics from group-title (e.g. "Entertainment;Family;General") or x_source
        if not topics and ch.get("group"):
            for part in re.split(r"[;|,]", ch["group"]):
                p = part.strip().lower()
                if p and p not in topics:
                    topics.append(p)
        if not topics and ch.get("x_source"):
            for part in ch["x_source"].split("|"):
                p = part.strip().lower()
                if p and p != "total" and len(p) > 2 and p not in topics:
                    topics.append(p)

        # 5. Ensure group-title has something useful if empty
        if not ch.get("group") and topics:
            ch["group"] = ";".join(t.title() for t in topics[:3])

        # 6. Language normalization & country-default fallback
        lang = normalize_lang(ch.get("language", ""))
        if not lang and ch.get("country"):
            lang = COUNTRY_DEFAULT_LANG.get(ch["country"], "")
        ch["language"] = lang
        ch["topics"] = topics

        # 7. Quality & protocol metadata
        if not ch.get("quality"):
            qm = QUALITY_NAME_RE.search(ch.get("name", "")) or QUALITY_ID_RE.search(tvg_id)
            if qm:
                ch["quality"] = qm.group(1).upper() if qm.group(1).upper() in ("4K", "UHD", "FHD", "HD", "SD") else qm.group(1).lower()
        ch["is_https"] = url.startswith("https://")
        if "is_nsfw" not in ch:
            ch["is_nsfw"] = "xxx" in topics or "adult" in topics


async def check_one_stream(
    session: aiohttp.ClientSession,
    sem: asyncio.Semaphore,
    ch: Dict,
    now_iso: str,
) -> None:
    url = ch["url"]
    async with sem:
        t_start = time.monotonic()
        try:
            async with session.get(
                url,
                allow_redirects=True,
                max_redirects=4,
            ) as resp:
                code = resp.status
                ch["http_code"] = code
                ch["last_checked_at"] = now_iso
                ch["latency_ms"] = int((time.monotonic() - t_start) * 1000)

                if code in (200, 206):
                    ctype = (resp.headers.get("Content-Type") or "").lower()
                    chunk = await resp.content.read(8192)
                    text_head = chunk.decode("utf-8", errors="ignore").lstrip()
                    head_lower = text_head[:300].lower()

                    is_html = head_lower.startswith("<!doctype") or head_lower.startswith("<html")
                    is_m3u = "#extm3u" in head_lower or "#extinf" in head_lower or "#ext-x-" in head_lower
                    is_media_bin = any(
                        t in ctype
                        for t in (
                            "video/",
                            "audio/",
                            "mpegurl",
                            "application/octet-stream",
                            "application/x-mpegurl",
                            "application/vnd.apple.mpegurl",
                        )
                    )

                    if is_html and not is_m3u:
                        _record_fail(ch)
                    elif is_m3u or is_media_bin or (len(chunk) > 0 and not text_head.startswith("{")):
                        ch["status"] = "online"
                        ch["fail_count"] = 0
                        ch["last_ok_at"] = now_iso
                        if is_m3u or "mpegurl" in ctype or url.lower().split("?")[0].endswith((".m3u8", ".m3u")):
                            ch["stream_format"] = "hls"
                        elif ctype.startswith("audio/"):
                            ch["stream_format"] = "audio"
                        else:
                            ch["stream_format"] = "stream"
                    else:
                        _record_fail(ch)
                elif code in (403, 451):
                    ch["status"] = "geo_blocked"
                    ch["fail_count"] = 0
                else:
                    _record_fail(ch)
        except Exception:
            ch["http_code"] = 0
            ch["last_checked_at"] = now_iso
            _record_fail(ch)


def _record_fail(ch: Dict) -> None:
    fails = int(ch.get("fail_count") or 0) + 1
    ch["fail_count"] = fails
    if fails >= MAX_FAILS_BEFORE_DEAD:
        ch["status"] = "dead"
    elif ch.get("status") == "online" and fails == 1:
        ch["status"] = "online"
    else:
        ch["status"] = "offline"


def select_batch(channels: Dict[str, Dict], batch_size: int) -> List[Dict]:
    now = utc_now()
    dead_cutoff = now - timedelta(days=DEAD_RECHECK_DAYS)

    pending: List[Dict] = []
    rotating: List[Tuple[str, Dict]] = []

    for ch in channels.values():
        status = ch.get("status", "pending")
        last_checked = ch.get("last_checked_at")

        if status == "pending" or not last_checked:
            pending.append(ch)
            continue

        if status == "dead":
            dt = parse_iso(last_checked)
            if dt and dt > dead_cutoff:
                continue

        rotating.append((last_checked, ch))

    pending.sort(key=lambda c: (0 if c.get("source") == "base" else 1, c.get("name", "")))
    rotating.sort(key=lambda pair: pair[0])

    selected = pending[:batch_size]
    if len(selected) < batch_size:
        needed = batch_size - len(selected)
        selected.extend(ch for _, ch in rotating[:needed])
    return selected


def format_extinf(ch: Dict) -> str:
    attrs = []
    if ch.get("tvg_id"):
        attrs.append(f'tvg-id="{ch["tvg_id"]}"')
    if ch.get("name"):
        safe_name = ch["name"].replace('"', "'")
        attrs.append(f'tvg-name="{safe_name}"')
    if ch.get("logo"):
        attrs.append(f'tvg-logo="{ch["logo"]}"')
    if ch.get("country"):
        attrs.append(f'tvg-country="{ch["country"]}"')
    if ch.get("language"):
        attrs.append(f'tvg-language="{ch["language"]}"')
    if ch.get("group"):
        safe_grp = ch["group"].replace('"', "'")
        attrs.append(f'group-title="{safe_grp}"')
    attr_str = (" " + " ".join(attrs)) if attrs else ""
    return f'#EXTINF:-1{attr_str},{ch.get("name", "Channel")}\n{ch["url"]}\n'


def write_outputs(state: Dict, checked_count: int) -> None:
    channels = list(state["channels"].values())
    channels.sort(
        key=lambda c: (
            0 if c.get("source") == "base" else 1,
            (c.get("group") or "zzz").lower(),
            (c.get("name") or "").lower(),
        )
    )

    online = [c for c in channels if c.get("status") == "online"]
    geo_blocked = [c for c in channels if c.get("status") == "geo_blocked"]
    pending = [c for c in channels if c.get("status") == "pending"]
    offline = [c for c in channels if c.get("status") == "offline"]
    dead = [c for c in channels if c.get("status") == "dead"]

    with open(PLAYLIST_ONLINE_FILE, "w", encoding="utf-8") as f:
        f.write("#EXTM3U\n")
        for ch in online:
            f.write(format_extinf(ch))

    with open(PLAYLIST_GEO_FILE, "w", encoding="utf-8") as f:
        f.write("#EXTM3U\n")
        for ch in online + geo_blocked:
            f.write(format_extinf(ch))

    library_items = [
        {
            "id": c["id"],
            "name": c["name"],
            "alt_names": c.get("alt_names", []),
            "url": c["url"],
            "tvg_id": c.get("tvg_id", ""),
            "group": c.get("group", ""),
            "topics": c.get("topics", []),
            "network": c.get("network", ""),
            "logo": c.get("logo", ""),
            "country": c.get("country", ""),
            "language": c.get("language", ""),
            "quality": c.get("quality", ""),
            "is_https": bool(c.get("is_https", c["url"].startswith("https://"))),
            "is_nsfw": bool(c.get("is_nsfw", False)),
            "format": c.get("stream_format", "hls"),
            "latency_ms": c.get("latency_ms"),
            "last_ok_at": c.get("last_ok_at"),
        }
        for c in online
    ]
    version_tag = utc_now().strftime("%Y%m%d-%H%M")
    with open(LIBRARY_JSON_FILE, "w", encoding="utf-8") as f:
        json.dump(
            {
                "version": version_tag,
                "count": len(library_items),
                "channels": library_items,
            },
            f,
            ensure_ascii=False,
            separators=(",", ":"),
        )

    # Build facets.json for instant filter dropdowns in apps
    def _count_facets(values) -> List[Dict]:
        counts: Dict[str, int] = {}
        for v in values:
            if v:
                counts[v] = counts.get(v, 0) + 1
        return [{"value": k, "count": n} for k, n in sorted(counts.items(), key=lambda x: (-x[1], x[0]))]

    facets_payload = {
        "version": version_tag,
        "online": len(library_items),
        "countries": _count_facets(c["country"] for c in library_items),
        "languages": _count_facets(c["language"] for c in library_items),
        "topics": _count_facets(t for c in library_items for t in c["topics"]),
        "networks": _count_facets(c["network"] for c in library_items),
        "qualities": _count_facets(c["quality"] for c in library_items),
        "formats": _count_facets(c["format"] for c in library_items),
    }
    with open(FACETS_JSON_FILE, "w", encoding="utf-8") as f:
        json.dump(facets_payload, f, indent=2, ensure_ascii=False)

    checked_dates = [c["last_checked_at"] for c in channels if c.get("last_checked_at")]
    version_payload = {
        "version": utc_now().strftime("%Y%m%d-%H%M"),
        "generated_at": utc_iso(),
        "total_sources": len(channels),
        "online": len(online),
        "geo_blocked": len(geo_blocked),
        "offline": len(offline),
        "pending": len(pending),
        "dead": len(dead),
        "checked_this_run": checked_count,
        "with_country": sum(1 for c in online if c.get("country")),
        "with_language": sum(1 for c in online if c.get("language")),
        "with_topics": sum(1 for c in online if c.get("topics")),
        "oldest_checked_at": min(checked_dates) if checked_dates else None,
        "newest_checked_at": max(checked_dates) if checked_dates else None,
        "iptv_org_etag": state["meta"].get("iptv_org_etag"),
    }
    with open(VERSION_FILE, "w", encoding="utf-8") as f:
        json.dump(version_payload, f, indent=2, ensure_ascii=False)

    print("[done]", json.dumps(version_payload))


async def main() -> None:
    t0 = time.time()
    state = load_state()
    state.setdefault("meta", {})
    active_urls = set()

    if BASE_M3U.exists():
        base_entries = parse_m3u_text(BASE_M3U.read_text(encoding="utf-8", errors="ignore"), "base")
        added_base = merge_sources(state, base_entries, active_urls)
        print(f"[base] parsed {len(base_entries)} entries, added {added_base} new")

    iptv_text, new_etag = await fetch_with_etag(
        IPTV_ORG_URL, state["meta"].get("iptv_org_etag"), "iptv-org index.m3u"
    )
    if iptv_text:
        org_entries = parse_m3u_text(iptv_text, "iptv-org")
        added_org = merge_sources(state, org_entries, active_urls)
        state["meta"]["iptv_org_etag"] = new_etag
        state["meta"]["iptv_org_last_sync"] = utc_iso()
        print(f"[iptv-org] parsed {len(org_entries)} entries, added {added_org} new")

    # Fetch iptv-org/api/channels.json for country & categories enrichment
    org_api_by_id: Dict[str, Dict] = {}
    api_text, new_api_etag = await fetch_with_etag(
        IPTV_ORG_CHANNELS_API, None, "iptv-org channels.json"
    )
    if api_text:
        try:
            for item in json.loads(api_text):
                if item.get("id"):
                    org_api_by_id[item["id"]] = item
            state["meta"]["iptv_org_api_etag"] = new_api_etag
        except Exception as e:
            print(f"[meta] api parse error: {e}")

    base_catalog = load_base_catalog()
    enrich_metadata(state["channels"], base_catalog, org_api_by_id)

    prune_cutoff = utc_now() - timedelta(days=DEAD_PRUNE_DAYS)
    to_delete = []
    for cid, ch in state["channels"].items():
        if ch.get("status") == "dead" and ch.get("url") not in active_urls:
            dt = parse_iso(ch.get("last_checked_at"))
            if dt and dt < prune_cutoff:
                to_delete.append(cid)
    for cid in to_delete:
        del state["channels"][cid]
    if to_delete:
        print(f"[prune] removed {len(to_delete)} obsolete dead channels")

    batch = select_batch(state["channels"], BATCH_SIZE)
    print(f"[verify] checking {len(batch)} channels (concurrency={CONCURRENCY}, timeout={REQUEST_TIMEOUT}s)...")

    ssl_ctx = ssl.create_default_context()
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE

    connector = aiohttp.TCPConnector(limit=CONCURRENCY, ssl=ssl_ctx, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT, connect=3.0)
    sem = asyncio.Semaphore(CONCURRENCY)
    now_iso = utc_iso()

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
        headers={"User-Agent": USER_AGENT},
    ) as session:
        tasks = [check_one_stream(session, sem, ch, now_iso) for ch in batch]
        await asyncio.gather(*tasks)

    save_state(state)
    write_outputs(state, len(batch))
    print(f"[elapsed] {time.time() - t0:.1f}s")


if __name__ == "__main__":
    asyncio.run(main())
