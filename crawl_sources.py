#!/usr/bin/env python3
"""
Automated crawler for fresh free Clash/V2Ray airport subscriptions & HTTP proxy sources.
- Discovers recently updated public repos via GitHub Search API
- Merges with curated seed subscription URLs
- Probes & validates each URL (HTTP 200 + valid proxy/sub content)
- Writes clean deduplicated lists to data/airport_subs.txt & data/http_proxy_sources.txt
"""
from __future__ import annotations

import base64
import concurrent.futures
import datetime
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

GH_TOKEN = os.environ.get("GH_TOKEN", "").strip()
OUT_DIR = Path("data")
OUT_DIR.mkdir(parents=True, exist_ok=True)

SEED_AIRPORT_SUBS = [
    "https://clash-sub-aggregator.a8515380f3.workers.dev/",
    "https://raw.githubusercontent.com/VPN-Subcription-Links/ClashX-V2Ray-TopFreeProxy/main/combine/clash.config.yaml",
    "https://raw.githubusercontent.com/mfuu/FreeProxies/master/sub.yaml",
    "https://raw.githubusercontent.com/Pawdroid/Free-servers/main/sub",
    "https://d.zrfme.com/vless-all",
    "https://kzeng.github.io/docs/clash.yaml",
    "https://raw.githubusercontent.com/0xRadikal/Free-v2ray-Configs/main/verified/configs_base64.txt",
    "https://blog.bgcbuilding.com/freeharbor/sub/verified.txt",
    "https://raw.githubusercontent.com/hello-world-1989/cn-news/refs/heads/main/clash-free.yaml",
]

SEED_HTTP_SOURCES = [
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/http.txt",
    "https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt",
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/http/data.txt",
]

GITHUB_QUERIES_AIRPORT = [
    "clash free pushed:>2026-01-01",
    "clash.yaml in:path pushed:>2026-01-01",
    "free-nodes clash pushed:>2026-01-01",
    "v2ray sub.yaml pushed:>2026-01-01",
]

GITHUB_QUERIES_HTTP = [
    "proxy-list http.txt pushed:>2026-01-01",
    "free-proxy-list http pushed:>2026-01-01",
]

RAW_SUB_CANDIDATES = (
    "clash.yaml",
    "sub.yaml",
    "clash.yml",
    "config.yaml",
    "sub",
    "nodes.yaml",
)


def gh_search_repos(query: str, per_page: int = 10) -> list[dict]:
    url = f"https://api.github.com/search/repositories?q={urllib.parse.quote(query)}&sort=updated&order=desc&per_page={per_page}"
    hdr = {"Accept": "application/vnd.github+json", "User-Agent": "proxy-source-crawler/1.0"}
    if GH_TOKEN:
        hdr["Authorization"] = f"Bearer {GH_TOKEN}"
    try:
        req = urllib.request.Request(url, headers=hdr)
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode("utf-8", "replace")).get("items") or []
    except Exception as e:
        print(f"[crawl] GH search err ({query[:30]}): {e}", flush=True)
        return []


def validate_airport_url(url: str) -> tuple[str, bool, int]:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "clash-verge/v2.0"})
        with urllib.request.urlopen(req, timeout=12) as r:
            if r.status != 200:
                return url, False, 0
            raw = r.read(512 * 1024).decode("utf-8", "replace")
        if "proxies:" in raw or "vmess://" in raw or "vless://" in raw or "trojan://" in raw or "ss://" in raw:
            return url, True, len(raw)
        # Try base64 decode check
        try:
            dec = base64.b64decode(raw.strip() + "===").decode("utf-8", "ignore")
            if any(p in dec for p in ("vmess://", "vless://", "trojan://", "ss://", "hysteria")):
                return url, True, len(raw)
        except Exception:
            pass
        return url, False, 0
    except Exception:
        return url, False, 0


def validate_http_source(url: str) -> tuple[str, bool, int]:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "proxy-source-crawler/1.0"})
        with urllib.request.urlopen(req, timeout=12) as r:
            if r.status != 200:
                return url, False, 0
            raw = r.read(256 * 1024).decode("utf-8", "replace")
        hits = len(re.findall(r"\b\d{1,3}(?:\.\d{1,3}){3}:\d{2,5}\b", raw))
        return url, hits >= 5, hits
    except Exception:
        return url, False, 0


DATE_URL_RE = re.compile(r"(?:20\d{2}[-/_.]?(?:0[1-9]|1[0-2])[-/_.]?(?:0[1-9]|[12]\d|3[01])|(?:0[1-9]|1[0-2])[-/_](?:0[1-9]|[12]\d|3[01])[-/_]20\d{2})")
SUB_URL_RE = re.compile(r"https?://[^\s\"'<>()\[\]]+")
SKIP_HOSTS = ("github.com", "t.me", "telegram.me", "shields.io", "img.shields.io", "badge", "youtube.com", "youtu.be", "twitter.com", "x.com", "google.com")


def is_fixed_sub_url(url: str) -> bool:
    low = url.lower()
    if DATE_URL_RE.search(low):
        return False
    if any(h in low for h in SKIP_HOSTS):
        return False
    if any(low.endswith(ext) for ext in (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico", ".html", ".htm", ".md", ".zip", ".exe", ".apk", ".dmg")):
        return False
    return any(k in low for k in ("clash", "sub", "node", "v2ray", "yaml", "yml", "raw.githubusercontent.com", "workers.dev", "pages.dev", "txt"))


def extract_readme_subs(repo_item: tuple[str, str]) -> list[str]:
    full, branch = repo_item
    out: list[str] = []
    for name in ("README.md", "readme.md"):
        url = f"https://raw.githubusercontent.com/{full}/{branch}/{name}"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "proxy-source-crawler/1.0"})
            with urllib.request.urlopen(req, timeout=8) as r:
                if r.status != 200:
                    continue
                txt = r.read(128 * 1024).decode("utf-8", "replace")
            for u in SUB_URL_RE.findall(txt):
                u = u.rstrip(".,;:)`\"'")
                if is_fixed_sub_url(u):
                    out.append(u)
            break
        except Exception:
            continue
    return out


def main() -> int:
    airport_candidates = set(SEED_AIRPORT_SUBS)
    http_candidates = set(SEED_HTTP_SOURCES)

    # Discover fresh airport repos via GitHub API (up to 100 repos per run)
    seen_repos: dict[str, str] = {}
    for q in GITHUB_QUERIES_AIRPORT:
        for repo in gh_search_repos(q, per_page=100):
            full = repo.get("full_name")
            branch = repo.get("default_branch") or "main"
            if full and full not in seen_repos:
                seen_repos[full] = branch
            if len(seen_repos) >= 100:
                break
        if len(seen_repos) >= 100:
            break

    print(f"[crawl] Discovered {len(seen_repos)} unique airport repos, scanning fixed files + README.md...", flush=True)
    for full, branch in seen_repos.items():
        for fn in RAW_SUB_CANDIDATES:
            airport_candidates.add(f"https://raw.githubusercontent.com/{full}/{branch}/{fn}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        for urls in ex.map(extract_readme_subs, list(seen_repos.items())):
            for u in urls:
                airport_candidates.add(u)

    # Discover fresh HTTP proxy list repos via GitHub API
    for q in GITHUB_QUERIES_HTTP:
        for repo in gh_search_repos(q, per_page=8):
            full = repo.get("full_name")
            branch = repo.get("default_branch") or "main"
            if not full:
                continue
            for fn in ("http.txt", "proxies/http.txt", "proxy-list-raw.txt"):
                http_candidates.add(f"https://raw.githubusercontent.com/{full}/{branch}/{fn}")

    print(f"[crawl] Validating {len(airport_candidates)} airport & {len(http_candidates)} http candidates...", flush=True)

    valid_airport: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        for url, ok, sz in ex.map(validate_airport_url, sorted(airport_candidates)):
            if ok:
                valid_airport.append(url)

    valid_http: list[str] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as ex:
        for url, ok, cnt in ex.map(validate_http_source, sorted(http_candidates)):
            if ok:
                valid_http.append(url)

    (OUT_DIR / "airport_subs.txt").write_text("\n".join(valid_airport) + "\n", encoding="utf-8")
    (OUT_DIR / "http_proxy_sources.txt").write_text("\n".join(valid_http) + "\n", encoding="utf-8")
    meta = {
        "updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "airport_subs_count": len(valid_airport),
        "http_sources_count": len(valid_http),
    }
    (OUT_DIR / "sources_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(f"[crawl] DONE: airport_subs={len(valid_airport)}, http_sources={len(valid_http)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
