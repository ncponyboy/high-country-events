"""
High Country Events Scraper
Scrapes multiple local event sites and writes high_country_events.json
to the repo root for GitHub Pages / mobile app consumption.

Required environment variables (GitHub Secrets):
  GEEKFLARE_API_KEY  — headless Chrome scraping API
  NPS_API_KEY        — NPS developer API key (free at nps.gov/subjects/developer)
"""

import asyncio
import hashlib
import html as html_lib
import json
import math
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

import aiohttp
from bs4 import BeautifulSoup

# ─────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────
GEEKFLARE_API_URL = "https://api.geekflare.com/webscraping"
GEEKFLARE_API_KEY = os.environ.get("GEEKFLARE_API_KEY", "")
NPS_API_KEY = os.environ.get("NPS_API_KEY", "")

OUTPUT_FILE = os.path.join(os.path.dirname(__file__), "..", "high_country_events.json")
ICS_OUTPUT_FILE = os.path.join(os.path.dirname(__file__), "..", "high_country_events.ics")
MANUAL_EVENTS_FILE = os.path.join(os.path.dirname(__file__), "..", "manual_events.json")

# Piney Creek feed: a second, tighter calendar for the Chase's Retreat tablets
PINEY_CREEK_ICS_FILE = os.path.join(os.path.dirname(__file__), "..", "piney_creek_events.ics")
PINEY_CREEK_ANYTIME_FILE = os.path.join(os.path.dirname(__file__), "..", "piney_creek_anytime.json")
PINEY_CREEK_HOME = (36.546, -81.326)
PINEY_CREEK_RADIUS_MILES = 35
PINEY_CREEK_DAYS = 60
PINEY_CREEK_FILL_DAYS = 14          # top up quiet days with an "anytime" idea this far out
PINEY_CREEK_MIN_EVENTS_PER_DAY = 2
PINEY_CREEK_EXCLUDED_SOURCES = {"High Country Press"}   # news headlines, not events
RECURRING_PROGRAM_SOURCES = {"NPS Blue Ridge Pkwy", "NC State Parks"}

# Region the main feed covers (centered on Boone)
REGION_CENTER = (36.2168, -81.6746)
REGION_RADIUS_MILES = 50

EASTERN = ZoneInfo("America/New_York")


def log_info(msg):    print(f"[INFO]  {msg}")
def log_warn(msg):    print(f"[WARN]  {msg}")
def log_error(msg):   print(f"[ERROR] {msg}")


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────
def clean_text(text: str) -> str:
    text = re.sub(r'<[^>]+>', '', text)
    text = re.sub(r'\s+', ' ', text)
    return text.strip()


def create_event_id(title: str, date: str, source: str) -> str:
    return hashlib.md5(f"{title}_{date}_{source}".encode()).hexdigest()[:12]


# Some WordPress "The Events Calendar" ICS exports leak bare month-navigation
# links (e.g. a stray "October 2026" VEVENT pointing at the generic /events/
# page) instead of a real event. No genuine event is ever titled just this.
BARE_MONTH_YEAR_RE = re.compile(
    r'^(January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{4}$',
    re.IGNORECASE,
)


def is_junk_title(title: str) -> bool:
    return bool(BARE_MONTH_YEAR_RE.match(title.strip()))


def miles_between(a, b) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 3959 * math.asin(math.sqrt(h))


def to_eastern_naive(dt: datetime) -> datetime:
    """Aware datetime -> naive Eastern wall-clock time (what the .ics files are written in)."""
    return dt.astimezone(EASTERN).replace(tzinfo=None)


def parse_date_time(month: str, day: str, year: int = None, time_str: str = "7pm") -> Optional[datetime]:
    try:
        if year is None:
            year = datetime.now().year
        event_date = datetime.strptime(f"{month} {day} {year}", "%B %d %Y")
        if event_date < datetime.now() - timedelta(days=30):
            event_date = datetime.strptime(f"{month} {day} {year + 1}", "%B %d %Y")
        hour, minute = 19, 0
        time_lower = time_str.lower().strip()
        if '-' in time_lower:
            time_lower = time_lower.split('-')[0].strip()
        time_match = re.search(r'(\d+)(?::(\d+))?\s*(am|pm)?', time_lower)
        if time_match:
            hour = int(time_match.group(1))
            if time_match.group(2):
                minute = int(time_match.group(2))
            am_pm = time_match.group(3)
            if am_pm == 'pm' and hour < 12:
                hour += 12
            elif am_pm == 'am' and hour == 12:
                hour = 0
            elif not am_pm and hour < 12:
                hour += 12
        event_date = event_date.replace(hour=hour, minute=minute)
        if event_date > datetime.now() + timedelta(days=365):
            return None
        return event_date
    except Exception as e:
        log_error(f"Error parsing date '{month} {day} {time_str}': {e}")
        return None


# Words that say nothing about which event it is, so two listings of the same
# show ("The Blue Ridge Opry" / "Blue Ridge Opry with Kelley Breiding") compare
# on the words that matter.
TITLE_STOPWORDS = {
    "a", "an", "the", "and", "&", "at", "with", "of", "in", "on", "for", "to",
    "featuring", "feat", "ft", "presents", "present", "live", "show", "night",
    "weekly", "event", "events", "nc", "va", "music",
}

# Aggregator sites re-list other organizers' events, often with rounded times
# or vague places. When two listings are the same event, the organizer's own
# listing keeps the time, place and link; these lose the tie.
AGGREGATOR_SOURCES = {
    "High Country Host", "High Country Press", "AmericanTowns Alleghany",
    "AmericanTowns Ashe", "Eventbrite", "High Country Events NC", "HappeningNext",
}

DUPLICATE_MAX_MINUTES_APART = 60


def _title_words(title: str) -> set:
    words = re.findall(r"[a-z0-9]+", html_lib.unescape(title).lower())
    return {w for w in words if w not in TITLE_STOPWORDS and len(w) > 1}


def _same_event(a: Dict, b: Dict) -> bool:
    """Two listings of one event: same day, starts within an hour, and the
    shorter title's meaningful words mostly appear in the longer one."""
    if a['date'][:10] != b['date'][:10]:
        return False
    try:
        gap = abs(datetime.fromisoformat(a['date']) - datetime.fromisoformat(b['date']))
    except ValueError:
        return False
    if gap > timedelta(minutes=DUPLICATE_MAX_MINUTES_APART):
        return False
    ta, tb = a['title'].lower().strip(), b['title'].lower().strip()
    if ta == tb or ta in tb or tb in ta:
        return True
    # Loose word matching only across sources: one source listing two events with
    # similar names ("First Day Hike" / "1st Day Hike" at two State Parks) means
    # two events, not one.
    if a.get('source') == b.get('source'):
        return False
    wa, wb = _title_words(a['title']), _title_words(b['title'])
    if not wa or not wb:
        return False
    shared = wa & wb
    return len(shared) >= 2 and len(shared) / min(len(wa), len(wb)) >= 0.6


def _merge_duplicate(keep: Dict, other: Dict) -> None:
    """Fold `other` into `keep`. The organizer's listing (not an aggregator)
    supplies date, place and link; the fuller title and description win."""
    keep_is_agg = keep.get('source') in AGGREGATOR_SOURCES
    other_is_agg = other.get('source') in AGGREGATOR_SOURCES
    if keep_is_agg and not other_is_agg:
        for k in ('date', 'location', 'url', 'latitude', 'longitude', 'source', 'id'):
            if other.get(k) not in (None, ''):
                keep[k] = other[k]
    if len(other.get('title', '')) > len(keep.get('title', '')):
        keep['title'] = other['title']
    if len(other.get('description') or '') > len(keep.get('description') or ''):
        keep['description'] = other['description']


def deduplicate_events(events: List[Dict]) -> List[Dict]:
    if not events:
        return []
    unique_events = []
    for event in events:
        for existing in unique_events:
            if _same_event(event, existing):
                _merge_duplicate(existing, event)
                break
        else:
            unique_events.append(event)
    return unique_events


async def fetch_url(url: str, session: aiohttp.ClientSession, extra_headers: dict = None) -> Optional[str]:
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5',
    }
    if extra_headers:
        headers.update(extra_headers)
    for attempt in range(2):
        try:
            response = await session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=20))
            if response.status == 200:
                text = await response.text()
                await response.release()
                return text
            log_warn(f"Got status {response.status} for {url}")
            await response.release()
        except Exception as e:
            if attempt == 1:
                log_error(f"Error fetching {url}: {e}")
            else:
                log_info(f"Retry for {url}")
    return None


def extract_title_from_html(html: str, match_pos: int, default_title: str) -> str:
    if match_pos <= 0:
        return default_title
    before_text = html[max(0, match_pos - 500):match_pos]
    title_patterns = [
        r'<h1[^>]*>([^<]+)</h1>\s*$',
        r'<h2[^>]*>([^<]+)</h2>\s*$',
        r'<h3[^>]*>([^<]+)</h3>\s*$',
        r'<h4[^>]*>([^<]+)</h4>\s*$',
        r'<strong>([^<]+)</strong>\s*$',
        r'class="[^"]*title[^"]*"[^>]*>([^<]+)<',
        r'([A-Z][A-Z\s\-\'&]{10,})\s*$',
    ]
    for pattern in title_patterns:
        match = re.search(pattern, before_text, re.IGNORECASE)
        if match:
            potential_title = clean_text(match.group(1))
            if len(potential_title.split()) >= 2 and not potential_title.isdigit():
                return potential_title.title()
    return default_title


# ─────────────────────────────────────────────
# Geekflare Web Scraping API helper
# ─────────────────────────────────────────────
async def fetch_with_geekflare(url: str, session: aiohttp.ClientSession) -> Optional[str]:
    if not GEEKFLARE_API_KEY:
        log_warn("GEEKFLARE_API_KEY not set — skipping JS-rendered scrape")
        return None
    payload = {"url": url, "format": "html"}
    headers = {"x-api-key": GEEKFLARE_API_KEY, "Content-Type": "application/json"}
    try:
        async with session.post(
            GEEKFLARE_API_URL, json=payload, headers=headers,
            timeout=aiohttp.ClientTimeout(total=45)
        ) as response:
            if response.status == 401:
                log_error("Geekflare: invalid API key (401)")
                return None
            if response.status == 402:
                log_error("Geekflare: out of credits (402)")
                return None
            if response.status not in (200, 201):
                log_error(f"Geekflare returned {response.status} for {url}")
                return None
            raw = await response.text()
            html = ""
            try:
                data = json.loads(raw)
                if isinstance(data, dict):
                    html = (
                        data.get("data", {}).get("content", "")
                        or data.get("data", {}).get("html", "")
                        or data.get("result", {}).get("content", "")
                        or data.get("result", {}).get("html", "")
                        or data.get("content", "")
                        or data.get("html", "")
                        or ""
                    )
                    if not html:
                        log_error(f"Geekflare JSON but no html field. Keys: {list(data.keys())}")
                        return None
                else:
                    log_error(f"Geekflare JSON but not a dict: {raw[:200]}")
                    return None
            except Exception:
                if raw.strip().startswith("<") or "<html" in raw.lower():
                    html = raw
                else:
                    log_error(f"Geekflare response not JSON or HTML: {raw[:300]}")
                    return None
            log_info(f"Geekflare fetched {len(html)} chars from {url}")
            return html
    except Exception as e:
        log_error(f"Geekflare fetch error for {url}: {e}")
        return None


# ─────────────────────────────────────────────
# iCal Parser Helper
# ─────────────────────────────────────────────
def parse_ical_feed(raw_ical: str, source_name: str, default_location: str,
                    default_lat: float, default_lon: float, source_url: str) -> List[Dict]:
    events = []
    seen = set()
    cutoff = datetime.now() - timedelta(hours=2)
    unfolded = re.sub(r'\r?\n[ \t]', '', raw_ical)
    vevent_re = re.compile(r'BEGIN:VEVENT(.*?)END:VEVENT', re.DOTALL)
    field_re = re.compile(r'^([A-Z][A-Z0-9-]*(?:;[^:]+)?):(.*)', re.MULTILINE)
    for vevent_match in vevent_re.finditer(unfolded):
        block = vevent_match.group(1)
        fields = {}
        for fm in field_re.finditer(block):
            key_full = fm.group(1)
            val = fm.group(2).strip()
            key = key_full.split(';')[0].upper()
            if key not in fields:
                fields[key] = val
        summary = fields.get('SUMMARY', '').replace('\\n', ' ').replace('\\,', ',').replace('\\;', ';').strip()
        dtstart = fields.get('DTSTART', '').strip()
        location = fields.get('LOCATION', default_location).replace('\\n', ', ').replace('\\,', ',').strip() or default_location
        description = fields.get('DESCRIPTION', '').replace('\\n', ' ').replace('\\,', ',').replace('\\;', ';').strip()
        url_field = fields.get('URL', source_url).strip()
        geo = fields.get('GEO', '')
        if not summary or not dtstart:
            continue
        is_utc = dtstart.upper().endswith('Z')
        dtstart_clean = dtstart.upper().rstrip('Z')
        try:
            if 'T' in dtstart_clean:
                dt_part, t_part = dtstart_clean.split('T', 1)
                t_part = t_part[:6].ljust(6, '0')
                event_date = datetime.strptime(dt_part + t_part, '%Y%m%d%H%M%S')
                if is_utc:
                    event_date = to_eastern_naive(event_date.replace(tzinfo=timezone.utc))
            else:
                event_date = datetime.strptime(dtstart_clean[:8], '%Y%m%d')
                event_date = event_date.replace(hour=19, minute=0)
        except Exception:
            continue
        if event_date < cutoff:
            continue
        title = clean_text(summary)
        if not title or is_junk_title(title):
            continue
        key = f"{title.lower()}_{event_date.date()}"
        if key in seen:
            continue
        seen.add(key)
        lat, lon = default_lat, default_lon
        if geo:
            geo_parts = geo.split(';')
            if len(geo_parts) == 2:
                try:
                    lat = float(geo_parts[0])
                    lon = float(geo_parts[1])
                except Exception:
                    pass
        events.append({
            "id": create_event_id(title, event_date.isoformat(), source_name),
            "title": title,
            "date": event_date.isoformat(),
            "location": clean_text(location)[:100],
            "description": clean_text(description)[:200] if description else '',
            "source": source_name,
            "url": url_field or source_url,
            "latitude": lat,
            "longitude": lon
        })
    return events


# ─────────────────────────────────────────────
# Scrapers
# ─────────────────────────────────────────────
async def scrape_high_country_host(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping High Country Host...")
    events = []
    try:
        url = "https://highcountryhost.com/High-Country-Events-Calendar"
        html = await fetch_url(url, session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        page_text = soup.get_text(separator='\n')
        lines = [l.strip() for l in page_text.split('\n') if l.strip()]
        date_pattern = re.compile(
            r'^(January|February|March|April|May|June|July|August|September|October|November|December|Daily)\s+'
            r'(\d{1,2})?[,:]?\s*'
            r'(\d{1,2}(?::\d{2})?(?:\s*-\s*\d{1,2}(?::\d{2})?)?\s*(?:am|pm)),\s*'
            r'([^,\n]{3,})',
            re.IGNORECASE
        )
        skip_lines = {
            'banner elk', 'beech mountain', 'blowing rock', 'boone', 'sparta',
            'west jefferson', 'wilkesboro', 'blue ridge parkway', 'lodging',
            'shopping', 'mountain towns', 'deals', 'things to do', 'dining',
            'high country events calendar', 'this week',
        }
        seen = set()
        i = 0
        while i < len(lines):
            line = lines[i]
            date_match = date_pattern.match(line)
            if not date_match:
                i += 1
                continue
            month_or_daily = date_match.group(1)
            day = date_match.group(2)
            time_raw = date_match.group(3).strip()
            venue = clean_text(date_match.group(4))
            time_match = re.search(r'(\d{1,2})(?::\d{2})?\s*(am|pm)', time_raw, re.IGNORECASE)
            time_str = f"{time_match.group(1)}{time_match.group(2)}" if time_match else "7pm"
            if month_or_daily.lower() == 'daily' or not day:
                i += 1
                continue
            event_date = parse_date_time(month_or_daily, day, time_str=time_str)
            if not event_date or event_date < datetime.now() - timedelta(hours=2):
                i += 1
                continue
            title = "High Country Event"
            for back in range(1, min(4, i + 1)):
                candidate = lines[i - back]
                if candidate.lower() in skip_lines or len(candidate) < 3 or len(candidate) > 80:
                    continue
                if date_pattern.match(candidate):
                    continue
                if candidate.isupper() or candidate.istitle() or re.match(r'[A-Z][A-Za-z\s\-&]{2,}', candidate):
                    title = candidate.title()
                    break
            key = f"{month_or_daily}{day}{title[:10]}"
            if key in seen:
                i += 1
                continue
            seen.add(key)
            nc_towns = ['NC', 'Boone', 'Blowing Rock', 'Banner Elk', 'West Jefferson',
                        'Sparta', 'Wilkesboro', 'Deep Gap', 'Beech Mountain', 'Valle Crucis']
            if not any(t in venue for t in nc_towns):
                venue += ', NC'
            events.append({
                "id": create_event_id(title, event_date.isoformat(), "High Country Host"),
                "title": title,
                "date": event_date.isoformat(),
                "location": venue,
                "description": "",
                "source": "High Country Host",
                "url": url,
                "latitude": 36.2168,
                "longitude": -81.6746
            })
            i += 1
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ High Country Host error: {e}")
    return events


async def scrape_alleghany_chamber(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Alleghany Chamber (via Geekflare)...")
    events = []
    url = "https://www.alleghanycountychamber.com/events/communityeventscalendar"
    html = await fetch_with_geekflare(url, session)
    if not html:
        return events
    try:
        soup = BeautifulSoup(html, "html.parser")
        event_items = (
            soup.find_all("div", class_=lambda c: c and "event" in c.lower())
            or soup.find_all("li", class_=lambda c: c and "event" in c.lower())
            or soup.find_all("article", class_=lambda c: c and "event" in c.lower())
        )
        if event_items:
            for item in event_items:
                try:
                    title_el = (
                        item.find("h2") or item.find("h3") or item.find("h4")
                        or item.find(class_=lambda c: c and "title" in c.lower())
                    )
                    if not title_el:
                        continue
                    title = title_el.get_text(strip=True)
                    if not title:
                        continue
                    date_el = item.find("time") or item.find(class_=lambda c: c and "date" in c.lower())
                    date_str = ""
                    if date_el:
                        date_str = date_el.get("datetime", "") or date_el.get_text(strip=True)
                    event_date = None
                    for fmt in ["%Y-%m-%dT%H:%M:%S", "%Y-%m-%d", "%B %d, %Y", "%b %d, %Y"]:
                        try:
                            event_date = datetime.strptime(date_str.strip(), fmt)
                            break
                        except ValueError:
                            continue
                    if not event_date:
                        dm = re.search(
                            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})',
                            item.get_text(), re.IGNORECASE
                        )
                        if dm:
                            event_date = parse_date_time(dm.group(1), dm.group(2))
                    if not event_date or event_date < datetime.now() - timedelta(hours=2):
                        continue
                    link_el = item.find("a", href=True)
                    link = link_el["href"] if link_el else url
                    if link and not link.startswith("http"):
                        link = f"https://www.alleghanycountychamber.com{link}"
                    loc_el = item.find(class_=lambda c: c and "location" in c.lower())
                    location = loc_el.get_text(strip=True) if loc_el else "Sparta, NC"
                    desc_el = item.find("p")
                    description = desc_el.get_text(strip=True) if desc_el else ""
                    events.append({
                        "id": create_event_id(title, event_date.isoformat(), "Alleghany Chamber"),
                        "title": title,
                        "date": event_date.isoformat(),
                        "location": location or "Sparta, NC",
                        "description": description,
                        "source": "Alleghany Chamber",
                        "url": link,
                        "latitude": 36.4905,
                        "longitude": -81.1701
                    })
                except Exception as e:
                    log_error(f"  ✗ Alleghany Chamber item parse error: {e}")
                    continue
        else:
            seen = set()
            for month, day in re.findall(
                r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})',
                html, re.IGNORECASE
            )[:15]:
                key = f"{month}{day}"
                if key in seen:
                    continue
                seen.add(key)
                event_date = parse_date_time(month, day)
                if event_date and event_date >= datetime.now() - timedelta(hours=2):
                    title = extract_title_from_html(html, html.find(f"{month} {day}"), "Community Event")
                    events.append({
                        "id": create_event_id(title, event_date.isoformat(), "Alleghany Chamber"),
                        "title": title,
                        "date": event_date.isoformat(),
                        "location": "Sparta, NC",
                        "description": "",
                        "source": "Alleghany Chamber",
                        "url": url,
                        "latitude": 36.4905,
                        "longitude": -81.1701
                    })
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ Alleghany Chamber parse error: {e}")
    return events


async def scrape_alleghany_arts(session: aiohttp.ClientSession) -> List[Dict]:
    """Alleghany Arts Council (Sparta). The site runs Modern Events Calendar on
    WordPress: its REST API lists the event posts (no dates), and each event
    page carries a schema.org Event with the real start time and venue. No
    Geekflare needed (switched 2026-12-10; the Geekflare scrape had stopped
    returning events)."""
    log_info("Scraping Alleghany Arts Council...")
    source = "Alleghany Arts Council"
    base = "https://www.alleghanyartscouncil.org"
    events: List[Dict] = []
    listing = await fetch_url(
        f"{base}/wp-json/wp/v2/mec-events?per_page=100&orderby=modified&order=desc"
        "&_fields=link,title,excerpt",
        session, extra_headers={"Accept": "application/json"},
    )
    if not listing:
        return events
    try:
        posts = json.loads(listing)
    except ValueError as e:
        log_error(f"  ✗ Alleghany Arts listing parse error: {e}")
        return events

    now = datetime.now()
    sem = asyncio.Semaphore(6)

    async def one(post: Dict) -> Optional[Dict]:
        link = post.get("link") or ""
        if not link:
            return None
        async with sem:
            page = await fetch_url(link, session)
        if not page:
            return None
        for block in re.findall(r'<script type="application/ld\+json">(.*?)</script>', page, re.S):
            try:
                data = json.loads(block)
            except ValueError:
                continue
            for item in (data if isinstance(data, list) else [data]):
                if not isinstance(item, dict) or item.get("@type") != "Event" or not item.get("startDate"):
                    continue
                try:
                    start = datetime.fromisoformat(item["startDate"])
                except ValueError:
                    continue
                start = to_eastern_naive(start) if start.tzinfo else start
                if start < now - timedelta(hours=2) or start > now + timedelta(days=365):
                    return None
                title = clean_text(html_lib.unescape((post.get("title") or {}).get("rendered", "") or item.get("name", "")))
                if not title:
                    return None
                loc = item.get("location") or {}
                if isinstance(loc, list):
                    loc = loc[0] if loc else {}
                address = loc.get("address") if isinstance(loc, dict) else ""
                if isinstance(address, dict):
                    address = ", ".join(v for v in (address.get("streetAddress"), address.get("addressLocality"), address.get("addressRegion")) if v)
                place = ", ".join(v for v in ((loc.get("name") if isinstance(loc, dict) else ""), address) if v)
                description = clean_text(html_lib.unescape(
                    item.get("description") or (post.get("excerpt") or {}).get("rendered", "")))
                return {
                    "id": create_event_id(title, start.isoformat(), source),
                    "title": title,
                    "date": start.isoformat(),
                    "location": place or "Sparta, NC",
                    "description": description[:500],
                    "source": source,
                    "url": link,
                    "latitude": 36.4905,
                    "longitude": -81.1701,
                }
        return None

    results = await asyncio.gather(*(one(p) for p in posts if isinstance(p, dict)), return_exceptions=True)
    seen = set()
    for r in results:
        if isinstance(r, dict) and (r["title"], r["date"]) not in seen:
            seen.add((r["title"], r["date"]))
            events.append(r)
    log_info(f"  ✓ Found {len(events)} upcoming events")
    return events


def _jsonld_events(page: str) -> List[Dict]:
    """Every schema.org Event in a page's JSON-LD blocks (plain, list, @graph or
    ItemList forms)."""
    found = []
    for block in re.findall(r'<script[^>]*ld\+json[^>]*>(.*?)</script>', page, re.S):
        try:
            data = json.loads(block)
        except ValueError:
            continue
        items = data if isinstance(data, list) else (data.get("@graph") or data.get("itemListElement") or [data])
        for item in items:
            if isinstance(item, dict) and isinstance(item.get("item"), dict):
                item = item["item"]
            if isinstance(item, dict) and "Event" in str(item.get("@type")) and item.get("startDate"):
                found.append(item)
    return found


def _event_from_jsonld(item: Dict, source: str, default_coords, default_place: str) -> Optional[Dict]:
    """One feed event from a schema.org Event, or None if it is past, too far
    out or unnamed."""
    title = clean_text(html_lib.unescape(item.get("name", "") or ""))
    if not title:
        return None
    try:
        start = datetime.fromisoformat(str(item["startDate"]).replace("Z", "+00:00"))
    except ValueError:
        return None
    start = to_eastern_naive(start) if start.tzinfo else start
    now = datetime.now()
    if start < now - timedelta(hours=2) or start > now + timedelta(days=365):
        return None
    loc = item.get("location") or {}
    if isinstance(loc, list):
        loc = loc[0] if loc else {}
    place, lat, lon = default_place, default_coords[0], default_coords[1]
    if isinstance(loc, dict):
        addr = loc.get("address") or {}
        if isinstance(addr, dict):
            addr = ", ".join(v for v in (addr.get("streetAddress"), addr.get("addressLocality"), addr.get("addressRegion")) if v)
        name = html_lib.unescape(loc.get("name") or "").rstrip(". ")
        parts = [name] if name else []
        if addr and addr not in name:
            parts.append(addr)
        place = ", ".join(parts) or default_place
        geo = loc.get("geo") or {}
        if isinstance(geo, dict) and geo.get("latitude") and geo.get("longitude"):
            try:
                lat, lon = float(geo["latitude"]), float(geo["longitude"])
            except (TypeError, ValueError):
                pass
    return {
        "id": create_event_id(title, start.isoformat(), source),
        "title": title,
        "date": start.isoformat(),
        "location": place,
        "description": clean_text(html_lib.unescape(item.get("description", "") or ""))[:500],
        "source": source,
        "url": item.get("url") or "",
        "latitude": lat,
        "longitude": lon,
    }


# highcountryeventsnc.com town pages near Piney Creek, with each town's center
# for events whose listing has no map point.
HCE_NC_TOWNS = {
    "jefferson": ((36.4204, -81.4734), "Jefferson, NC"),
    "west-jefferson": ((36.4034, -81.4929), "West Jefferson, NC"),
    "lansing": ((36.4976, -81.5079), "Lansing, NC"),
    "todd": ((36.3043, -81.5976), "Todd, NC"),
}


async def scrape_high_country_events_nc(session: aiohttp.ClientSession) -> List[Dict]:
    """highcountryeventsnc.com: community events by town (churches, library,
    clubs, music). Each town/month page carries schema.org Events for roughly
    the next week; the scraper runs every two days, so the window keeps up.
    Added 2026-12-10 (found via Nextdoor)."""
    log_info("Scraping highcountryeventsnc.com town pages...")
    source = "High Country Events NC"
    now = datetime.now()
    months = [now.strftime("%B").lower(), (now.replace(day=1) + timedelta(days=32)).strftime("%B").lower()]
    events: List[Dict] = []
    seen = set()
    for town, (coords, place) in HCE_NC_TOWNS.items():
        for month in months:
            page = await fetch_url(f"https://highcountryeventsnc.com/towns/{town}/{month}", session)
            if not page:
                continue
            for item in _jsonld_events(page):
                ev = _event_from_jsonld(item, source, coords, place)
                if ev and (ev["title"], ev["date"]) not in seen:
                    seen.add((ev["title"], ev["date"]))
                    events.append(ev)
            await asyncio.sleep(1)
    log_info(f"  ✓ Found {len(events)} events")
    return events


# happeningnext.com city pages near Piney Creek. Its Sparta page is the best
# source found for Alleghany County community events.
HAPPENINGNEXT_CITIES = {
    "sparta-nc": ((36.5054, -81.1209), "Sparta, NC"),
    "jefferson-nc": ((36.4204, -81.4734), "Jefferson, NC"),
}


async def scrape_happeningnext(session: aiohttp.ClientSession) -> List[Dict]:
    """happeningnext.com city pages (schema.org Events). Added 2026-12-10
    (found via Nextdoor)."""
    log_info("Scraping happeningnext.com city pages...")
    source = "HappeningNext"
    events: List[Dict] = []
    seen = set()
    sem = asyncio.Semaphore(2)

    async def with_time(item: Dict) -> Dict:
        # City pages give the date only ("2026-12-11"); the event's own page
        # has the start time. Keep the city-page item if that fetch fails.
        if len(str(item.get("startDate", ""))) > 10 or not item.get("url"):
            return item
        async with sem:
            page = await fetch_url(item["url"], session)
            await asyncio.sleep(0.5)
        for full in _jsonld_events(page or ""):
            if len(str(full.get("startDate", ""))) > 10:
                return {**item, **full}
        return item

    for city, (coords, place) in HAPPENINGNEXT_CITIES.items():
        page = await fetch_url(f"https://happeningnext.com/{city}", session)
        if not page:
            continue
        today = datetime.now().date().isoformat()
        listed = [i for i in _jsonld_events(page) if str(i.get("startDate", ""))[:10] >= today]
        for item in await asyncio.gather(*(with_time(i) for i in listed)):
            ev = _event_from_jsonld(item, source, coords, place)
            if ev and (ev["title"], ev["date"]) not in seen:
                seen.add((ev["title"], ev["date"]))
                events.append(ev)
        await asyncio.sleep(1)
    log_info(f"  ✓ Found {len(events)} events")
    return events


def _parse_americantowns_html(soup, source_url, source_name, lat, lon, default_location) -> List[Dict]:
    events = []
    event_items = (
        soup.find_all("div", class_=lambda c: c and "event-item" in c.lower())
        or soup.find_all("div", class_=lambda c: c and "event-card" in c.lower())
        or soup.find_all("article", class_=lambda c: c and "event" in c.lower())
        or soup.find_all("li", class_=lambda c: c and "event" in c.lower())
        or soup.find_all("div", class_=lambda c: c and "event" in c.lower())
    )
    for item in event_items:
        try:
            title_el = (
                item.find("h2") or item.find("h3") or item.find("h4")
                or item.find(class_=lambda c: c and "title" in c.lower())
                or item.find(class_=lambda c: c and "name" in c.lower())
            )
            if not title_el:
                continue
            title = title_el.get_text(strip=True)
            if not title:
                continue
            date_el = (
                item.find("time")
                or item.find(class_=lambda c: c and "date" in c.lower())
                or item.find(class_=lambda c: c and "when" in c.lower())
            )
            date_str = ""
            if date_el:
                date_str = date_el.get("datetime", "") or date_el.get_text(strip=True)
            event_date = None
            for fmt in ["%Y-%m-%dT%H:%M:%S", "%Y-%m-%d", "%B %d, %Y", "%b %d, %Y"]:
                try:
                    event_date = datetime.strptime(date_str.strip(), fmt)
                    break
                except ValueError:
                    continue
            if not event_date:
                dm = re.search(
                    r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})',
                    item.get_text(), re.IGNORECASE
                )
                if dm:
                    event_date = parse_date_time(dm.group(1), dm.group(2))
            if not event_date or event_date < datetime.now() - timedelta(hours=2):
                continue
            link_el = item.find("a", href=True)
            link = link_el["href"] if link_el else source_url
            if link and link.startswith("/"):
                link = f"https://www.americantowns.com{link}"
            loc_el = item.find(class_=lambda c: c and ("location" in c.lower() or "venue" in c.lower()))
            location = loc_el.get_text(strip=True) if loc_el else default_location
            desc_el = item.find("p")
            description = desc_el.get_text(strip=True) if desc_el else ""
            events.append({
                "id": create_event_id(title, event_date.isoformat(), source_name),
                "title": title,
                "date": event_date.isoformat(),
                "location": location or default_location,
                "description": description,
                "source": source_name,
                "url": link,
                "latitude": lat,
                "longitude": lon
            })
        except Exception as e:
            log_error(f"  ✗ AmericanTowns item parse error: {e}")
            continue
    return events


async def scrape_americantowns_alleghany(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping AmericanTowns Alleghany (via Geekflare)...")
    events = []
    url = "https://www.americantowns.com/alleghany-county-nc/events/"
    html = await fetch_with_geekflare(url, session)
    if not html:
        return events
    try:
        soup = BeautifulSoup(html, "html.parser")
        events = _parse_americantowns_html(soup, url, "AmericanTowns Alleghany", 36.4905, -81.1701, "Alleghany County, NC")
        if not events:
            seen = set()
            for month, day in re.findall(
                r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})',
                html, re.IGNORECASE
            )[:15]:
                key = f"{month}{day}"
                if key in seen:
                    continue
                seen.add(key)
                event_date = parse_date_time(month, day)
                if event_date and event_date >= datetime.now() - timedelta(hours=2):
                    title = extract_title_from_html(html, html.find(f"{month} {day}"), "Local Event")
                    events.append({
                        "id": create_event_id(title, event_date.isoformat(), "AmericanTowns Alleghany"),
                        "title": title,
                        "date": event_date.isoformat(),
                        "location": "Alleghany County, NC",
                        "description": "",
                        "source": "AmericanTowns Alleghany",
                        "url": url,
                        "latitude": 36.4905,
                        "longitude": -81.1701
                    })
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ AmericanTowns Alleghany parse error: {e}")
    return events


async def scrape_americantowns_ashe(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping AmericanTowns Ashe (via Geekflare)...")
    events = []
    url = "https://www.americantowns.com/ashe-county-nc/events/"
    html = await fetch_with_geekflare(url, session)
    if not html:
        return events
    try:
        soup = BeautifulSoup(html, "html.parser")
        events = _parse_americantowns_html(soup, url, "AmericanTowns Ashe", 36.4332, -81.4990, "Ashe County, NC")
        if not events:
            seen = set()
            for month, day in re.findall(
                r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})',
                html, re.IGNORECASE
            )[:15]:
                key = f"{month}{day}"
                if key in seen:
                    continue
                seen.add(key)
                event_date = parse_date_time(month, day)
                if event_date and event_date >= datetime.now() - timedelta(hours=2):
                    title = extract_title_from_html(html, html.find(f"{month} {day}"), "Local Event")
                    events.append({
                        "id": create_event_id(title, event_date.isoformat(), "AmericanTowns Ashe"),
                        "title": title,
                        "date": event_date.isoformat(),
                        "location": "Ashe County, NC",
                        "description": "",
                        "source": "AmericanTowns Ashe",
                        "url": url,
                        "latitude": 36.4332,
                        "longitude": -81.4990
                    })
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ AmericanTowns Ashe parse error: {e}")
    return events


async def scrape_ashe_chamber(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Ashe County Events...")
    events = []
    date_re_full = re.compile(
        r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
        r'(\d{1,2}),?\s*(\d{4})?', re.IGNORECASE
    )
    date_re_short = re.compile(r'(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\.?\s+(\d{1,2})', re.IGNORECASE)
    month_abbr = {
        'jan': 'January', 'feb': 'February', 'mar': 'March', 'apr': 'April',
        'may': 'May', 'jun': 'June', 'jul': 'July', 'aug': 'August',
        'sep': 'September', 'oct': 'October', 'nov': 'November', 'dec': 'December'
    }
    sources = [
        ("https://www.ashecountyarts.org/events/", "Ashe County Arts", 36.4332, -81.4990, "Ashe County, NC"),
        ("https://ashechamber.com/calendar.php?caltype=2", "Ashe Chamber", 36.4332, -81.4990, "Ashe County, NC"),
    ]
    for url, label, lat, lng, location in sources:
        html = await fetch_url(url, session)
        if not html or len(html) < 500:
            continue
        soup = BeautifulSoup(html, 'html.parser')
        seen = set()
        found = []
        for heading in soup.find_all(['h2', 'h3', 'h4']):
            link = heading.find('a')
            title_text = clean_text(link.get_text() if link else heading.get_text())
            if not title_text or len(title_text) < 4:
                continue
            event_url = link.get('href', '') if link else ''
            if event_url and not event_url.startswith('http'):
                event_url = f"https://www.ashecountyarts.org{event_url}"
            container = heading.parent
            search_text = container.get_text() if container else ''
            dm = date_re_full.search(search_text)
            if dm:
                month = dm.group(1).title()
                day = dm.group(2)
                year = int(dm.group(3)) if dm.group(3) else datetime.now().year
            else:
                dm2 = date_re_short.search(search_text)
                if not dm2:
                    continue
                month = month_abbr.get(dm2.group(1).lower()[:3], dm2.group(1).title())
                day = dm2.group(2)
                year = datetime.now().year
            event_date = parse_date_time(month, day, year=year, time_str="10am")
            if not event_date or event_date < datetime.now() - timedelta(hours=2):
                continue
            key = f"{title_text.lower()}_{event_date.date()}"
            if key in seen:
                continue
            seen.add(key)
            found.append({
                "id": create_event_id(title_text, event_date.isoformat(), label),
                "title": title_text,
                "date": event_date.isoformat(),
                "location": location,
                "description": "",
                "source": label,
                "url": event_url or url,
                "latitude": lat,
                "longitude": lng
            })
        if found:
            events.extend(found)
            log_info(f"  ✓ Found {len(found)} events from {label}")
            break
    if not events:
        log_warn("  ⚠ Ashe Chamber: all sources returned no events")
    return events


async def scrape_stay_blue_ridge(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Stay Blue Ridge...")
    events = []
    try:
        ical_url = "https://www.stayblueridge.com/events-list/?ical=1"
        html = await fetch_url(ical_url, session)
        if html and 'BEGIN:VCALENDAR' in html:
            vevent_pattern = re.compile(r'BEGIN:VEVENT(.*?)END:VEVENT', re.DOTALL)
            for vevent_match in vevent_pattern.finditer(html):
                block = vevent_match.group(1)
                m = re.search(r'^SUMMARY[^:]*:(.*?)(?=\r?\n[A-Z])', block, re.MULTILINE | re.DOTALL)
                summary = m.group(1).replace('\n ', '').replace('\r\n ', '').replace('\r', '').strip() if m else ''
                m = re.search(r'^DTSTART[^:]*:(.*?)(?=\r?\n[A-Z])', block, re.MULTILINE | re.DOTALL)
                dtstart = m.group(1).replace('\n ', '').replace('\r\n ', '').replace('\r', '').strip() if m else ''
                m = re.search(r'^LOCATION[^:]*:(.*?)(?=\r?\n[A-Z])', block, re.MULTILINE | re.DOTALL)
                location = (m.group(1).replace('\n ', '').replace('\r\n ', '').replace('\r', '').strip() if m else '') or "Blue Ridge, NC"
                m = re.search(r'^DESCRIPTION[^:]*:(.*?)(?=\r?\n[A-Z])', block, re.MULTILINE | re.DOTALL)
                desc = m.group(1).replace('\n ', '').replace('\r\n ', '').replace('\r', '').strip() if m else ''
                m = re.search(r'^URL[^:]*:(.*?)(?=\r?\n[A-Z])', block, re.MULTILINE | re.DOTALL)
                url_field = (m.group(1).replace('\n ', '').replace('\r\n ', '').replace('\r', '').strip() if m else '') or ical_url
                if not summary or not dtstart:
                    continue
                try:
                    dtstart_clean = re.sub(r'[TZ]', ' ', dtstart).strip()
                    if len(dtstart_clean) >= 15:
                        event_date = datetime.strptime(dtstart_clean[:15], "%Y%m%d %H%M%S")
                    else:
                        event_date = datetime.strptime(dtstart_clean[:8], "%Y%m%d")
                        event_date = event_date.replace(hour=19)
                except Exception:
                    continue
                if event_date < datetime.now() - timedelta(hours=2):
                    continue
                title = clean_text(summary.replace('\\n', ' ').replace('\\,', ','))
                desc_clean = clean_text(desc.replace('\\n', ' ').replace('\\,', ','))[:200] if desc else ""
                events.append({
                    "id": create_event_id(title, event_date.isoformat(), "Stay Blue Ridge"),
                    "title": title,
                    "date": event_date.isoformat(),
                    "location": clean_text(location),
                    "description": desc_clean,
                    "source": "Stay Blue Ridge",
                    "url": url_field,
                    "latitude": 36.4458,
                    "longitude": -81.4264
                })
            if events:
                log_info(f"  ✓ Found {len(events)} events via iCal")
                return events
        log_warn("  ⚠ Stay Blue Ridge: iCal unavailable or blocked")
    except Exception as e:
        log_error(f"  ✗ Stay Blue Ridge error: {e}")
    return events


async def scrape_old_barn_winery(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Old Barn Winery...")
    events = []
    try:
        url = "https://oldbarnwinery.com/events-calendar"
        html = await fetch_url(url, session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        lines = [l.strip() for l in soup.get_text(separator='\n').split('\n') if l.strip()]
        date_pattern = re.compile(
            r'(Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),?\s+'
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2})\s+FROM\s+(\d{1,2}(?::\d{2})?)\s*[-–]\s*(\d{1,2}(?::\d{2})?)\s*(AM|PM)',
            re.IGNORECASE
        )
        date_simple = re.compile(
            r'(Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),?\s+'
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2})', re.IGNORECASE
        )
        seen = set()
        i = 0
        while i < len(lines):
            line = lines[i]
            date_match = date_pattern.search(line)
            simple_match = date_simple.search(line) if not date_match else None
            if date_match:
                month, day = date_match.group(2), date_match.group(3)
                time_str = f"{date_match.group(4)}{date_match.group(6)}"
            elif simple_match:
                month, day, time_str = simple_match.group(2), simple_match.group(3), "2pm"
            else:
                i += 1
                continue
            event_date = parse_date_time(month, day, time_str=time_str)
            key = f"{month}{day}"
            if event_date and key not in seen and event_date >= datetime.now() - timedelta(hours=2):
                seen.add(key)
                title = "Live Music at Old Barn Winery"
                if i + 1 < len(lines):
                    candidate = lines[i + 1]
                    if 3 < len(candidate) < 80 and not date_pattern.search(candidate) and 'FROM' not in candidate.upper():
                        title = candidate.title()
                description = ""
                if i + 2 < len(lines):
                    desc = lines[i + 2]
                    if len(desc) > 30 and not date_pattern.search(desc):
                        description = desc[:200]
                events.append({
                    "id": create_event_id(title, event_date.isoformat(), "Old Barn Winery"),
                    "title": title,
                    "date": event_date.isoformat(),
                    "location": "Old Barn Winery, Sparta NC",
                    "description": description,
                    "source": "Old Barn Winery",
                    "url": url,
                    "latitude": 36.5054,
                    "longitude": -81.1190
                })
            i += 1
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ Old Barn Winery error: {e}")
    return events


async def fetch_tribe_events(session: aiohttp.ClientSession, base_url: str, source_name: str,
                             days: int = 45, max_pages: int = 20) -> Optional[List[Dict]]:
    """Events from a WordPress "The Events Calendar" REST API, with each venue's own coordinates.
    Only events within REGION_RADIUS_MILES of REGION_CENTER are kept. Returns None if the API fails."""
    events = []
    start = datetime.now(EASTERN).strftime('%Y-%m-%d')
    end = (datetime.now(EASTERN) + timedelta(days=days)).strftime('%Y-%m-%d')
    page = 1
    while page <= max_pages:
        api_url = (f"{base_url}/wp-json/tribe/events/v1/events"
                   f"?per_page=50&page={page}&start_date={start}&end_date={end}")
        try:
            async with session.get(api_url, headers={"User-Agent": "Mozilla/5.0"},
                                   timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status != 200:
                    log_warn(f"  ⚠ {source_name} events API returned HTTP {resp.status}")
                    return None if page == 1 else events
                data = await resp.json(content_type=None)
        except Exception as e:
            log_warn(f"  ⚠ {source_name} events API error: {e}")
            return None if page == 1 else events
        for item in data.get("events", []):
            venue = item.get("venue") or {}
            try:
                lat, lon = float(venue.get("geo_lat")), float(venue.get("geo_lng"))
            except (TypeError, ValueError):
                continue
            if miles_between(REGION_CENTER, (lat, lon)) > REGION_RADIUS_MILES:
                continue
            title = clean_text(html_lib.unescape(item.get("title", "")))
            if not title or is_junk_title(title):
                continue
            try:
                event_date = datetime.strptime(item["start_date"], '%Y-%m-%d %H:%M:%S')
            except (KeyError, ValueError):
                continue
            venue_name = clean_text(html_lib.unescape(venue.get("venue", "")))
            city = venue.get("city", "")
            location = ", ".join(x for x in (venue_name, city, venue.get("state", "")) if x)
            description = clean_text(html_lib.unescape(item.get("excerpt") or item.get("description") or ""))
            events.append({
                "id": create_event_id(title, event_date.isoformat(), source_name),
                "title": title,
                "date": event_date.isoformat(),
                "location": location[:100] or "Blue Ridge, NC",
                "description": description[:200],
                "source": source_name,
                "url": item.get("url") or base_url,
                "latitude": lat,
                "longitude": lon
            })
        if page >= data.get("total_pages", 1):
            break
        page += 1
    return events


async def scrape_blue_ridge_music(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Blue Ridge Music NC...")
    events = await fetch_tribe_events(session, "https://www.blueridgemusicnc.com", "Blue Ridge Music NC")
    if events is not None:
        log_info(f"  ✓ Found {len(events)} events via events API")
        return events
    return await _scrape_blue_ridge_music_html(session)


async def scrape_beech_mountain(session: aiohttp.ClientSession) -> List[Dict]:
    """Beech Mountain via The Events Calendar REST API. Its venues carry no geo
    coordinates, so every event gets Beech Mountain's own coordinates (~14 mi from
    REGION_CENTER, well inside the radius). Can't use fetch_tribe_events, which drops
    any event lacking venue geo."""
    log_info("Scraping Beech Mountain...")
    events = []
    source_name = "Beech Mountain"
    BEECH_LAT, BEECH_LON = 36.2520, -81.9185
    base_url = "https://www.beechmtn.com"
    start = datetime.now(EASTERN).strftime('%Y-%m-%d')
    end = (datetime.now(EASTERN) + timedelta(days=180)).strftime('%Y-%m-%d')
    page = 1
    seen = set()
    try:
        while page <= 20:
            api_url = (f"{base_url}/wp-json/tribe/events/v1/events"
                       f"?per_page=50&page={page}&start_date={start}&end_date={end}")
            async with session.get(api_url, headers={"User-Agent": "Mozilla/5.0"},
                                   timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status != 200:
                    log_warn(f"  ⚠ Beech Mountain events API returned HTTP {resp.status}")
                    break
                data = await resp.json(content_type=None)
            for item in data.get("events", []):
                title = clean_text(html_lib.unescape(item.get("title", "")))
                if not title or is_junk_title(title):
                    continue
                try:
                    event_date = datetime.strptime(item["start_date"], '%Y-%m-%d %H:%M:%S')
                except (KeyError, ValueError):
                    continue
                if event_date < datetime.now() - timedelta(hours=2):
                    continue
                key = f"{title.lower()}_{event_date.date()}"
                if key in seen:
                    continue
                seen.add(key)
                venue = item.get("venue") or {}
                venue_name = clean_text(html_lib.unescape(venue.get("venue", "")))
                location = ", ".join(x for x in (venue_name, "Beech Mountain", "NC") if x)
                description = clean_text(html_lib.unescape(item.get("excerpt") or item.get("description") or ""))
                events.append({
                    "id": create_event_id(title, event_date.isoformat(), source_name),
                    "title": title,
                    "date": event_date.isoformat(),
                    "location": location[:100],
                    "description": description[:200],
                    "source": source_name,
                    "url": item.get("url") or base_url,
                    "latitude": BEECH_LAT,
                    "longitude": BEECH_LON
                })
            if page >= data.get("total_pages", 1):
                break
            page += 1
        log_info(f"  ✓ Found {len(events)} events via events API")
    except Exception as e:
        log_error(f"  ✗ Beech Mountain error: {e}")
    return events


async def _scrape_blue_ridge_music_html(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("  Falling back to Blue Ridge Music NC web pages...")
    events = []
    try:
        url = "https://www.blueridgemusicnc.com/events/"
        html = await fetch_url(url, session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        seen = set()
        date_pattern = re.compile(
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2})\s*@\s*(\d{1,2}:\d{2}\s*(?:am|pm))', re.IGNORECASE
        )
        date_pattern_year = re.compile(
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2}),?\s+(\d{4})', re.IGNORECASE
        )
        for h4 in soup.find_all('h4'):
            try:
                link = h4.find('a')
                if not link:
                    continue
                title = clean_text(link.get_text())
                if not title or len(title) < 4:
                    continue
                event_url = link.get('href', url)
                if event_url and not event_url.startswith('http'):
                    event_url = f"https://www.blueridgemusicnc.com{event_url}"
                event_date = None
                container = h4
                for _ in range(6):
                    container = container.parent
                    if container is None:
                        break
                    container_text = container.get_text()
                    dm = date_pattern.search(container_text)
                    if dm:
                        event_date = parse_date_time(dm.group(1), dm.group(2), time_str=dm.group(3))
                        break
                    dm2 = date_pattern_year.search(container_text)
                    if dm2:
                        event_date = parse_date_time(dm2.group(1), dm2.group(2), year=int(dm2.group(3)), time_str="7pm")
                        break
                if not event_date or event_date < datetime.now() - timedelta(hours=2):
                    continue
                key = f"{title.lower()}_{event_date.date()}"
                if key in seen:
                    continue
                seen.add(key)
                events.append({
                    "id": create_event_id(title, event_date.isoformat(), "Blue Ridge Music NC"),
                    "title": title,
                    "date": event_date.isoformat(),
                    "location": "Blue Ridge, NC",
                    "description": "",
                    "source": "Blue Ridge Music NC",
                    "url": event_url,
                    "latitude": 36.2168,
                    "longitude": -81.6746
                })
            except Exception as e:
                log_error(f"  Blue Ridge Music item error: {e}")
                continue
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ Blue Ridge Music error: {e}")
    return events


async def scrape_explore_boone(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping High Country Press...")
    events = []
    try:
        seen = set()
        sources = ["https://www.hcpress.com/events", "https://www.hcpress.com/"]
        date_re = re.compile(
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2}),?\s*(\d{4})?', re.IGNORECASE
        )
        when_re = re.compile(
            r'When:\s*(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2}),?\s*(\d{4})?', re.IGNORECASE
        )
        skip_titles = {
            'events', 'front page', 'sports', 'crime', 'letters', 'business',
            'obits', 'weather', 'politics', 'app state', 'about', 'read more',
            'obituaries', 'skip to content', 'high country press'
        }
        for url in sources:
            html = await fetch_url(url, session)
            if not html or len(html) < 1000:
                continue
            soup = BeautifulSoup(html, 'html.parser')
            for article in soup.find_all(['article', 'div'], class_=lambda c: c and ('post' in c or 'entry' in c or 'article' in c)):
                heading = article.find(['h2', 'h3', 'h4'])
                if not heading:
                    continue
                link = heading.find('a')
                if not link:
                    continue
                title_text = clean_text(link.get_text())
                if not title_text or len(title_text) < 5 or title_text.lower() in skip_titles:
                    continue
                event_url = link.get('href', url)
                article_text = article.get_text()
                dm = when_re.search(article_text) or date_re.search(article_text)
                if not dm:
                    continue
                month = dm.group(1).title()
                day = dm.group(2)
                year = int(dm.group(3)) if dm.group(3) else datetime.now().year
                event_date = parse_date_time(month, day, year=year, time_str="10am")
                if not event_date or event_date < datetime.now() - timedelta(hours=2):
                    continue
                key = f"{title_text.lower()}_{event_date.date()}"
                if key in seen:
                    continue
                seen.add(key)
                events.append({
                    "id": create_event_id(title_text, event_date.isoformat(), "High Country Press"),
                    "title": title_text,
                    "date": event_date.isoformat(),
                    "location": "Boone, NC",
                    "description": "",
                    "source": "High Country Press",
                    "url": event_url,
                    "latitude": 36.2168,
                    "longitude": -81.6746
                })
            if events:
                log_info(f"  ✓ Found {len(events)} events from {url}")
                break
        if not events:
            log_warn("  ⚠ High Country Press: no events found")
    except Exception as e:
        log_error(f"  ✗ High Country Press error: {e}")
    return events


async def scrape_appalachian_theatre(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Appalachian Theatre...")
    events = []
    source_name = "Appalachian Theatre"
    base_url = "https://www.apptheatre.org"
    try:
        json_raw = await fetch_url(f"{base_url}/events-and-tickets?format=json", session)
        if json_raw:
            try:
                upcoming = json.loads(json_raw).get("upcoming", [])
            except ValueError:
                upcoming = []
            for item in upcoming:
                title_text = clean_text(html_lib.unescape(item.get("title", "")))
                if not title_text or not item.get("startDate"):
                    continue
                event_date = to_eastern_naive(
                    datetime.fromtimestamp(item["startDate"] / 1000, tz=timezone.utc))
                events.append({
                    "id": create_event_id(title_text, event_date.isoformat(), source_name),
                    "title": title_text,
                    "date": event_date.isoformat(),
                    "location": "Appalachian Theatre, 559 W King St, Boone, NC",
                    "description": clean_text(html_lib.unescape(item.get("excerpt", "")))[:200],
                    "source": source_name,
                    "url": base_url + item.get("fullUrl", "/events-and-tickets"),
                    "latitude": 36.2157,
                    "longitude": -81.6752
                })
            if events:
                log_info(f"  ✓ Found {len(events)} events via JSON")
                return events
        ical_raw = await fetch_url(f"{base_url}/events-and-tickets?format=ical", session)
        if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
            events = parse_ical_feed(
                ical_raw, source_name,
                "Appalachian Theatre, 559 W King St, Boone, NC",
                36.2157, -81.6752, f"{base_url}/events-and-tickets"
            )
            if events:
                log_info(f"  ✓ Found {len(events)} events via iCal")
                return events
        html = await fetch_url(f"{base_url}/events-and-tickets", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        seen = set()
        date_re = re.compile(
            r'(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),?\s+'
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2}),?\s+(\d{4})', re.IGNORECASE
        )
        time_re = re.compile(r'(\d{1,2}:\d{2}\s*(?:AM|PM))', re.IGNORECASE)
        for h1 in soup.find_all('h1'):
            link = h1.find('a')
            if not link:
                continue
            title_text = clean_text(link.get_text())
            if not title_text or len(title_text) < 3 or title_text.lower() in ('upcoming events', 'events', 'tickets'):
                continue
            event_slug = link.get('href', '')
            event_url = (base_url + event_slug) if event_slug.startswith('/') else event_slug or f"{base_url}/events-and-tickets"
            block = h1.parent
            dm = None
            for _ in range(3):
                if block and block.parent:
                    block = block.parent
                    dm = date_re.search(block.get_text())
                    if dm:
                        break
            if not dm:
                continue
            month, day, year = dm.group(1).title(), dm.group(2), int(dm.group(3))
            block_text = block.get_text() if block else ''
            tm = time_re.search(block_text)
            event_date = parse_date_time(month, day, year=year, time_str=tm.group(1) if tm else "7:00 PM")
            if not event_date or event_date < datetime.now() - timedelta(hours=2):
                continue
            key = f"{title_text.lower()}_{event_date.date()}"
            if key in seen:
                continue
            seen.add(key)
            events.append({
                "id": create_event_id(title_text, event_date.isoformat(), source_name),
                "title": title_text,
                "date": event_date.isoformat(),
                "location": "Appalachian Theatre, 559 W King St, Boone, NC",
                "description": "",
                "source": source_name,
                "url": event_url,
                "latitude": 36.2157,
                "longitude": -81.6752
            })
        log_info(f"  ✓ Found {len(events)} events via HTML")
    except Exception as e:
        log_error(f"  ✗ Appalachian Theatre error: {e}")
    return events


async def scrape_ashe_county_arts(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Ashe County Arts Council...")
    events = []
    source_name = "Ashe County Arts"
    homepage_url = "https://ashecountyarts.org"
    try:
        ical_raw = await fetch_url(f"{homepage_url}/events/?ical=1", session)
        if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
            events = parse_ical_feed(
                ical_raw, source_name,
                "Ashe Arts Center, 303 School Ave, West Jefferson, NC",
                36.4013, -81.4874, f"{homepage_url}/events/"
            )
            if events:
                log_info(f"  ✓ Found {len(events)} events via iCal")
                return events
        html = await fetch_url(f"{homepage_url}/events/", session) or await fetch_url(homepage_url + "/", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        seen = set()
        date_re = re.compile(
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2}),?\s+(\d{4})', re.IGNORECASE
        )
        time_re = re.compile(r'(\d{1,2}(?::\d{2})?\s*(?:am|pm))', re.IGNORECASE)
        skip_titles = {'view all events', 'all events', 'upcoming events', 'contact us', 'home'}
        for heading in soup.find_all(['h2', 'h3', 'h4']):
            link = heading.find('a')
            if not link:
                continue
            title_text = clean_text(link.get_text())
            if not title_text or len(title_text) < 4 or title_text.lower() in skip_titles:
                continue
            event_url = link.get('href', f"{homepage_url}/events/")
            if event_url and event_url.startswith('/'):
                event_url = homepage_url + event_url
            container = heading.parent
            container_text = container.get_text() if container else ''
            dm = date_re.search(container_text)
            if not dm and container and container.parent:
                dm = date_re.search(container.parent.get_text())
            if not dm:
                continue
            month, day, year = dm.group(1).title(), dm.group(2), int(dm.group(3))
            tm = time_re.search(container_text)
            event_date = parse_date_time(month, day, year=year, time_str=tm.group(1) if tm else "7:00 pm")
            if not event_date or event_date < datetime.now() - timedelta(hours=2):
                continue
            key = f"{title_text.lower()}_{event_date.date()}"
            if key in seen:
                continue
            seen.add(key)
            events.append({
                "id": create_event_id(title_text, event_date.isoformat(), source_name),
                "title": title_text,
                "date": event_date.isoformat(),
                "location": "Ashe Arts Center, 303 School Ave, West Jefferson, NC",
                "description": "",
                "source": source_name,
                "url": event_url,
                "latitude": 36.4013,
                "longitude": -81.4874
            })
        log_info(f"  ✓ Found {len(events)} events via HTML")
    except Exception as e:
        log_error(f"  ✗ Ashe County Arts error: {e}")
    return events


async def scrape_downtown_boone(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Downtown Boone Events...")
    events = []
    source_name = "Downtown Boone"
    base_url = "https://downtownboonenc.com"
    try:
        ical_raw = await fetch_url(f"{base_url}/events/?ical=1", session)
        if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
            events = parse_ical_feed(
                ical_raw, source_name, "Downtown Boone, NC",
                36.2168, -81.6746, f"{base_url}/events/"
            )
            if events:
                log_info(f"  ✓ Found {len(events)} events via iCal")
                return events
        html = await fetch_url(f"{base_url}/events/list/", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        seen = set()
        date_re = re.compile(
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2})(?:,?\s+(\d{4}))?', re.IGNORECASE
        )
        at_date_re = re.compile(
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2})\s*@\s*(\d{1,2}:\d{2}\s*(?:am|pm))', re.IGNORECASE
        )
        time_re = re.compile(r'(\d{1,2}:\d{2}\s*(?:am|pm))', re.IGNORECASE)
        skip_titles = {'events', 'upcoming events', 'all events', 'list', 'month', 'week', 'day', 'today'}
        articles = soup.find_all(['article', 'li'], class_=lambda c: c and 'tribe' in (' '.join(c) if isinstance(c, list) else c)) or soup.find_all(['h4', 'h3'])
        for element in articles:
            heading = element.find(['h2', 'h3', 'h4']) if element.name in ('article', 'li') else element
            if not heading:
                continue
            link = heading.find('a')
            if not link:
                continue
            title_text = clean_text(link.get_text())
            if not title_text or len(title_text) < 4 or title_text.lower() in skip_titles:
                continue
            event_url = link.get('href', f"{base_url}/events/")
            block_text = element.get_text() if element.name in ('article', 'li') else (heading.parent.get_text() if heading.parent else heading.get_text())
            adm = at_date_re.search(block_text)
            if adm:
                month, day, time_str = adm.group(1).title(), adm.group(2), adm.group(3)
                year = datetime.now().year
                yr_m = re.search(r'\b(202\d)\b', block_text)
                if yr_m:
                    year = int(yr_m.group(1))
            else:
                dm = date_re.search(block_text)
                if not dm:
                    continue
                month, day = dm.group(1).title(), dm.group(2)
                year = int(dm.group(3)) if dm.group(3) else datetime.now().year
                tm = time_re.search(block_text)
                time_str = tm.group(1) if tm else "7:00 pm"
            event_date = parse_date_time(month, day, year=year, time_str=time_str)
            if not event_date or event_date < datetime.now() - timedelta(hours=2):
                continue
            key = f"{title_text.lower()}_{event_date.date()}"
            if key in seen:
                continue
            seen.add(key)
            events.append({
                "id": create_event_id(title_text, event_date.isoformat(), source_name),
                "title": title_text,
                "date": event_date.isoformat(),
                "location": "Downtown Boone, NC",
                "description": "",
                "source": source_name,
                "url": event_url,
                "latitude": 36.2168,
                "longitude": -81.6746
            })
        log_info(f"  ✓ Found {len(events)} events via HTML")
    except Exception as e:
        log_error(f"  ✗ Downtown Boone error: {e}")
    return events


async def scrape_grandfather_mountain(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Grandfather Mountain Events...")
    events = []
    source_name = "Grandfather Mountain"
    base_url = "https://grandfather.com"
    try:
        ical_raw = await fetch_url(f"{base_url}/events/?ical=1", session)
        if ical_raw and 'BEGIN:VCALENDAR' in ical_raw:
            events = parse_ical_feed(
                ical_raw, source_name,
                "Grandfather Mountain, 2050 Blowing Rock Hwy, Linville, NC",
                36.0979, -81.8140, f"{base_url}/event-calendar/"
            )
            if events:
                log_info(f"  ✓ Found {len(events)} events via iCal")
                return events
        html = await fetch_url(f"{base_url}/event-calendar/", session)
        if not html:
            return events
        soup = BeautifulSoup(html, 'html.parser')
        seen = set()
        date_re = re.compile(
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+'
            r'(\d{1,2}),?\s+(\d{4})', re.IGNORECASE
        )
        time_re = re.compile(r'(\d{1,2}(?::\d{2})?\s*(?:am|pm))', re.IGNORECASE)
        skip_titles = {'event calendar', 'upcoming', 'all events', 'daily programs', 'buy tickets'}
        blocks = soup.find_all(['article', 'div', 'li'], class_=lambda c: c and 'tribe' in (' '.join(c) if isinstance(c, list) else c)) or soup.find_all(['h3', 'h4'])
        for element in blocks:
            heading = element.find(['h2', 'h3', 'h4']) if element.name in ('article', 'div', 'li') else element
            if not heading:
                continue
            link = heading.find('a')
            if not link:
                continue
            title_text = clean_text(link.get_text())
            if not title_text or len(title_text) < 4 or title_text.lower() in skip_titles:
                continue
            event_url = link.get('href', f"{base_url}/event-calendar/")
            if event_url.startswith('/'):
                event_url = base_url + event_url
            block_text = element.get_text() if element.name in ('article', 'div', 'li') else (heading.parent.get_text() if heading.parent else heading.get_text())
            dm = date_re.search(block_text)
            if not dm:
                continue
            month, day, year = dm.group(1).title(), dm.group(2), int(dm.group(3))
            tm = time_re.search(block_text)
            event_date = parse_date_time(month, day, year=year, time_str=tm.group(1) if tm else "10:00 am")
            if not event_date or event_date < datetime.now() - timedelta(hours=2):
                continue
            key = f"{title_text.lower()}_{event_date.date()}"
            if key in seen:
                continue
            seen.add(key)
            events.append({
                "id": create_event_id(title_text, event_date.isoformat(), source_name),
                "title": title_text,
                "date": event_date.isoformat(),
                "location": "Grandfather Mountain, 2050 Blowing Rock Hwy, Linville, NC",
                "description": "",
                "source": source_name,
                "url": event_url,
                "latitude": 36.0979,
                "longitude": -81.8140
            })
        log_info(f"  ✓ Found {len(events)} events via HTML")
    except Exception as e:
        log_error(f"  ✗ Grandfather Mountain error: {e}")
    return events


async def scrape_boonerang(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Generating Boonerang Festival events (hardcoded 2026)...")
    events = []
    source_name = "Boonerang Festival"
    fest_url = "https://www.boonerangfest.com"
    boonerang_events = [
        {
            "title": "Boone's Got Talent — Boonerang 2026",
            "date": datetime(2026, 6, 18, 19, 0),
            "location": "Appalachian Theatre, 559 W King St, Boone, NC",
            "description": "Competition for a spot at Boonerang Music & Arts Festival, with cash prizes including $500 top prize.",
            "lat": 36.2157, "lon": -81.6752,
        },
        {
            "title": "Boonerang Music & Arts Festival — Free Shows & Silent Disco",
            "date": datetime(2026, 6, 19, 18, 0),
            "location": "Downtown Boone, NC",
            "description": "Free live music on multiple stages throughout downtown Boone. Evening silent disco.",
            "lat": 36.2168, "lon": -81.6746,
        },
        {
            "title": "Boonerang Music & Arts Festival — Main Street Festival",
            "date": datetime(2026, 6, 20, 11, 0),
            "location": "Downtown Boone, NC",
            "description": "All-day free street festival with music on multiple stages, local food and beer, vendor market, kids zone.",
            "lat": 36.2168, "lon": -81.6746,
        },
        {
            "title": "Boonerang International Parade of Nations",
            "date": datetime(2026, 6, 21, 12, 0),
            "location": "N Depot St & Queen St, Boone, NC",
            "description": "International Parade of Nations celebrating cultural diversity.",
            "lat": 36.2168, "lon": -81.6746,
        },
    ]
    now = datetime.now()
    for item in boonerang_events:
        if item["date"] < now - timedelta(hours=2):
            continue
        events.append({
            "id": create_event_id(item["title"], item["date"].isoformat(), source_name),
            "title": item["title"],
            "date": item["date"].isoformat(),
            "location": item["location"],
            "description": item["description"],
            "source": source_name,
            "url": fest_url,
            "latitude": item["lat"],
            "longitude": item["lon"]
        })
    log_info(f"  ✓ Generated {len(events)} Boonerang events")
    return events


async def scrape_nps_blueridge(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping NPS Blue Ridge Parkway events...")
    events = []
    source_name = "NPS Blue Ridge Pkwy"
    if not NPS_API_KEY:
        log_warn("  ⚠ NPS_API_KEY not set — skipping")
        return events
    try:
        api_url = f"https://developer.nps.gov/api/v1/events?parkCode=blri&limit=50&api_key={NPS_API_KEY}"
        resp = await session.get(api_url, timeout=aiohttp.ClientTimeout(total=20))
        if resp.status == 401:
            log_error("  ✗ NPS API: invalid key (401)")
            await resp.release()
            return events
        if resp.status != 200:
            log_warn(f"  ⚠ NPS API returned HTTP {resp.status}")
            await resp.release()
            return events
        data = await resp.json()
        await resp.release()
        cutoff = datetime.now() - timedelta(hours=2)
        seen = set()
        for item in data.get("data", []):
            title_text = clean_text(item.get("title", ""))
            if not title_text:
                continue
            dates_list = item.get("dates", [])
            times_list = item.get("times", [])
            if not dates_list:
                continue
            lat = float(item["latitude"]) if item.get("latitude") else 36.1430
            lon = float(item["longitude"]) if item.get("longitude") else -81.8576
            location_str = clean_text(item.get("location", "")) or "Blue Ridge Parkway, NC"
            description_str = clean_text(item.get("description", ""))[:200]
            info_url = item.get("infoURL", "https://www.nps.gov/blri/planyourvisit/events.htm")
            for i_date, date_str in enumerate(dates_list):
                try:
                    yr, mo, dy = date_str.split("-")
                    base_hour, base_min = 10, 0
                    if i_date < len(times_list):
                        ts = times_list[i_date].get("timestart", "10:00 AM")
                        t_m = re.match(r'(\d{1,2}):(\d{2})\s*(AM|PM)', ts.strip(), re.IGNORECASE)
                        if t_m:
                            base_hour = int(t_m.group(1))
                            base_min = int(t_m.group(2))
                            if t_m.group(3).upper() == 'PM' and base_hour != 12:
                                base_hour += 12
                            elif t_m.group(3).upper() == 'AM' and base_hour == 12:
                                base_hour = 0
                    event_date = datetime(int(yr), int(mo), int(dy), base_hour, base_min)
                except Exception:
                    continue
                if event_date < cutoff:
                    continue
                key = f"{title_text.lower()}_{event_date.date()}"
                if key in seen:
                    continue
                seen.add(key)
                events.append({
                    "id": create_event_id(title_text, event_date.isoformat(), source_name),
                    "title": title_text,
                    "date": event_date.isoformat(),
                    "location": location_str,
                    "description": description_str,
                    "source": source_name,
                    "url": info_url or "https://www.nps.gov/blri/planyourvisit/events.htm",
                    "latitude": lat,
                    "longitude": lon
                })
        log_info(f"  ✓ Found {len(events)} NPS Blue Ridge Parkway events")
    except Exception as e:
        log_error(f"  ✗ NPS error: {e}")
    return events


async def scrape_eventbrite(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping Eventbrite events near Boone, NC...")
    events = []
    source_name = "Eventbrite"
    urls = [
        "https://www.eventbrite.com/d/nc--boone/events/",
        "https://www.eventbrite.com/d/nc--west-jefferson/events/",
    ]
    try:
        cutoff = datetime.now() - timedelta(hours=2)
        seen = set()
        for url in urls:
            html = await fetch_url(url, session)
            if not html or len(html) < 1000 or any(x in html for x in ['Verify you are a human', 'cf-challenge', 'Just a moment']):
                html = await fetch_with_geekflare(url, session)
            if not html or len(html) < 1000:
                continue
            jsonld_matches = re.findall(
                r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
                html, re.DOTALL | re.IGNORECASE
            )
            for jsonld_str in jsonld_matches:
                try:
                    data = json.loads(jsonld_str.strip())
                    items = data if isinstance(data, list) else [data]
                    for item in items:
                        if not isinstance(item, dict) or 'Event' not in item.get('@type', ''):
                            continue
                        title_text = clean_text(item.get('name', ''))
                        if not title_text or len(title_text) < 4:
                            continue
                        start_date = item.get('startDate', '')
                        if not start_date:
                            continue
                        try:
                            dt_clean = re.sub(r'[+-]\d{2}:\d{2}$', '', start_date)
                            event_date = datetime.strptime(dt_clean[:16], '%Y-%m-%dT%H:%M')
                        except Exception:
                            continue
                        if event_date < cutoff:
                            continue
                        location = "Boone, NC area"
                        loc_obj = item.get('location', {})
                        if isinstance(loc_obj, dict):
                            venue_name = clean_text(loc_obj.get('name', ''))
                            addr_obj = loc_obj.get('address', {})
                            if isinstance(addr_obj, dict):
                                parts = [p for p in [venue_name, addr_obj.get('streetAddress', ''), addr_obj.get('addressLocality', ''), addr_obj.get('addressRegion', '')] if p]
                                if parts:
                                    location = ', '.join(parts)[:100]
                            elif venue_name:
                                location = venue_name
                        key = f"{title_text.lower()}_{event_date.date()}"
                        if key in seen:
                            continue
                        seen.add(key)
                        events.append({
                            "id": create_event_id(title_text, event_date.isoformat(), source_name),
                            "title": title_text,
                            "date": event_date.isoformat(),
                            "location": location,
                            "description": clean_text(item.get('description', ''))[:200],
                            "source": source_name,
                            "url": item.get('url', url),
                            "latitude": 36.2168,
                            "longitude": -81.6746
                        })
                except Exception:
                    continue
            if events:
                log_info(f"  ✓ Found {len(events)} Eventbrite events")
                break
        if not events:
            log_warn("  ⚠ Eventbrite: no events found")
    except Exception as e:
        log_error(f"  ✗ Eventbrite error: {e}")
    return events


# ─────────────────────────────────────────────
# Manual Events — reads manual_events.json from repo root
# ─────────────────────────────────────────────
def load_manual_events() -> List[Dict]:
    try:
        with open(MANUAL_EVENTS_FILE, "r") as f:
            data = json.load(f)
        return data if isinstance(data, list) else data.get("events", [])
    except FileNotFoundError:
        return []
    except Exception as e:
        log_error(f"  ✗ Could not load manual_events.json: {e}")
        return []


async def scrape_manual_events(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Loading manual events...")
    events = []
    try:
        raw_events = load_manual_events()
        cutoff = datetime.now() - timedelta(hours=2)
        date_formats = [
            "%Y-%m-%dT%H:%M:%S", "%B %d, %Y at %I:%M %p",
            "%B %d, %Y at %I %p", "%B %d, %Y", "%Y-%m-%d",
        ]
        for event in raw_events:
            if not event.get("title") or not event.get("date"):
                continue
            event_date = None
            for fmt in date_formats:
                try:
                    event_date = datetime.strptime(event["date"].strip(), fmt)
                    break
                except ValueError:
                    continue
            if not event_date or event_date < cutoff:
                continue
            event["date"] = event_date.isoformat()
            event.setdefault("id", create_event_id(event["title"], event["date"], "Manual"))
            event.setdefault("source", "Manual")
            event.setdefault("url", "")
            event.setdefault("description", "")
            event.setdefault("location", "High Country, NC")
            event.setdefault("latitude", 36.2168)
            event.setdefault("longitude", -81.6746)
            events.append(event)
        log_info(f"  ✓ Loaded {len(events)} manual events")
    except Exception as e:
        log_error(f"  ✗ Error loading manual events: {e}")
    return events


async def scrape_rex_theater(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping The Rex Theater (Galax, VA)...")
    events = []
    source_name = "Rex Theater"
    # The site moved off www (2026-12): www now answers with a bare "Redirecting..." page.
    base_url = "https://rex.theater"
    try:
        page = await fetch_url(f"{base_url}/", session)
        if not page:
            return events
        for block in re.findall(r'<script[^>]*ld\+json[^>]*>(.*?)</script>', page, re.DOTALL):
            try:
                data = json.loads(block)
            except ValueError:
                continue
            items = data if isinstance(data, list) else data.get("@graph", [data])
            for item in items:
                if not isinstance(item, dict) or "Event" not in str(item.get("@type")):
                    continue
                title_text = clean_text(html_lib.unescape(item.get("name", "")))
                raw_start = item.get("startDate", "") or ""
                has_time = True
                try:
                    # Current site: ISO 8601 in UTC with the real showtime
                    event_date = to_eastern_naive(datetime.fromisoformat(raw_start.replace("Z", "+00:00")))
                except ValueError:
                    try:
                        # Older site listed dates only; shows are usually in the evening
                        event_date = datetime.strptime(raw_start, "%b %d, %Y").replace(hour=19)
                        has_time = False
                    except ValueError:
                        continue
                if not title_text or event_date < datetime.now() - timedelta(hours=2):
                    continue
                offers = item.get("offers") or {}
                if isinstance(offers, list):
                    offers = offers[0] if offers else {}
                events.append({
                    "id": create_event_id(title_text, event_date.isoformat(), source_name),
                    "title": title_text,
                    "date": event_date.isoformat(),
                    "location": "The Rex Theater, 113 E Grayson St, Galax, VA",
                    "description": "" if has_time else "Showtime isn't listed online - check the ticket page.",
                    "source": source_name,
                    "url": offers.get("url") or base_url,
                    "latitude": 36.6612,
                    "longitude": -80.9240
                })
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ Rex Theater error: {e}")
    return events


async def scrape_nc_state_parks(session: aiohttp.ClientSession) -> List[Dict]:
    log_info("Scraping NC State Parks programs...")
    events = []
    source_name = "NC State Parks"
    try:
        for page in range(1, 11):
            api_url = f"https://events.dncr.nc.gov/api/2/events?days=60&pp=100&page={page}"
            async with session.get(api_url, headers={"User-Agent": "Mozilla/5.0"},
                                   timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status != 200:
                    log_warn(f"  ⚠ NC State Parks API returned HTTP {resp.status}")
                    break
                data = await resp.json(content_type=None)
            for wrapper in data.get("events", []):
                item = wrapper.get("event", {})
                geo = item.get("geo") or {}
                try:
                    lat, lon = float(geo["latitude"]), float(geo["longitude"])
                except (KeyError, TypeError, ValueError):
                    continue
                if miles_between(REGION_CENTER, (lat, lon)) > REGION_RADIUS_MILES:
                    continue
                title_text = clean_text(item.get("title", ""))
                if not title_text or "cancel" in title_text.lower():
                    continue
                for inst in item.get("event_instances", []):
                    start = (inst.get("event_instance") or {}).get("start", "")
                    try:
                        event_date = to_eastern_naive(datetime.fromisoformat(start))
                    except ValueError:
                        continue
                    events.append({
                        "id": create_event_id(title_text, event_date.isoformat(), source_name),
                        "title": title_text,
                        "date": event_date.isoformat(),
                        "location": clean_text(item.get("location_name", ""))[:100] or "NC State Park",
                        "description": clean_text(item.get("description_text", ""))[:200],
                        "source": source_name,
                        "url": item.get("localist_url") or "https://www.ncparks.gov/events",
                        "latitude": lat,
                        "longitude": lon
                    })
            if page >= (data.get("page") or {}).get("total", 1):
                break
        log_info(f"  ✓ Found {len(events)} events")
    except Exception as e:
        log_error(f"  ✗ NC State Parks error: {e}")
    return events


# ─────────────────────────────────────────────
# iCalendar (.ics) export
# ─────────────────────────────────────────────
DEFAULT_EVENT_DURATION = timedelta(hours=2)


def _ics_escape(text: str) -> str:
    text = text or ""
    text = text.replace("\\", "\\\\").replace(";", "\\;").replace(",", "\\,")
    text = text.replace("\r\n", "\\n").replace("\n", "\\n")
    return text


def _ics_fold(line: str) -> str:
    # RFC 5545: lines longer than 75 octets get folded with a leading space.
    if len(line) <= 75:
        return line
    parts = [line[:75]]
    rest = line[75:]
    while rest:
        parts.append(" " + rest[:74])
        rest = rest[74:]
    return "\r\n".join(parts)


def write_ics(events: List[Dict], path: str, calendar_name: str = "High Country Events") -> None:
    now_stamp = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    lines = [
        "BEGIN:VCALENDAR",
        "VERSION:2.0",
        "PRODID:-//High Country Events//scraper.py//EN",
        "CALSCALE:GREGORIAN",
        "METHOD:PUBLISH",
        f"X-WR-CALNAME:{calendar_name}",
    ]
    for event in events:
        try:
            start = datetime.fromisoformat(event["date"])
        except (KeyError, ValueError):
            continue
        end = start + DEFAULT_EVENT_DURATION
        summary = _ics_escape(event.get("title", "Untitled Event"))
        location = _ics_escape(event.get("location", ""))
        source = event.get("source", "")
        url = event.get("url", "")
        description_bits = [event.get("description", "")]
        if source:
            description_bits.append(f"Source: {source}")
        if url:
            description_bits.append(url)
        description = _ics_escape("\n".join(b for b in description_bits if b))

        lines.append("BEGIN:VEVENT")
        lines.append(f"UID:{event.get('id') or create_event_id(summary, event['date'], source)}@highcountryevents")
        lines.append(f"DTSTAMP:{now_stamp}")
        if event.get("all_day"):
            lines.append(f"DTSTART;VALUE=DATE:{start.strftime('%Y%m%d')}")
            lines.append(f"DTEND;VALUE=DATE:{(start + timedelta(days=1)).strftime('%Y%m%d')}")
        else:
            lines.append(f"DTSTART:{start.strftime('%Y%m%dT%H%M%S')}")
            lines.append(f"DTEND:{end.strftime('%Y%m%dT%H%M%S')}")
        lines.append(_ics_fold(f"SUMMARY:{summary}"))
        if location:
            lines.append(_ics_fold(f"LOCATION:{location}"))
        if description:
            lines.append(_ics_fold(f"DESCRIPTION:{description}"))
        if url:
            lines.append(_ics_fold(f"URL:{url}"))
        lines.append("END:VEVENT")

    lines.append("END:VCALENDAR")

    with open(path, "w", newline="") as f:
        f.write("\r\n".join(lines) + "\r\n")


# ─────────────────────────────────────────────
# Piney Creek feed (Chase's Retreat tablets)
# ─────────────────────────────────────────────
def build_piney_creek_events(all_events: List[Dict], now: datetime) -> List[Dict]:
    """Nearby events only, each recurring ranger program once a week, and an "anytime"
    idea on quiet days so the tablet never shows an empty or all-lecture day."""
    horizon = now + timedelta(days=PINEY_CREEK_DAYS)
    nearby = []
    last_program_date: Dict[str, datetime] = {}
    for event in all_events:
        if event.get("source") in PINEY_CREEK_EXCLUDED_SOURCES:
            continue
        try:
            start = datetime.fromisoformat(event["date"])
            distance = miles_between(PINEY_CREEK_HOME, (float(event["latitude"]), float(event["longitude"])))
        except (KeyError, TypeError, ValueError):
            continue
        if distance > PINEY_CREEK_RADIUS_MILES or start > horizon:
            continue
        if event.get("source") in RECURRING_PROGRAM_SOURCES:
            key = event["title"].lower()
            if key in last_program_date and start - last_program_date[key] < timedelta(days=7):
                continue
            last_program_date[key] = start
        nearby.append(event)

    try:
        with open(PINEY_CREEK_ANYTIME_FILE) as f:
            anytime_ideas = json.load(f)
    except (OSError, ValueError) as e:
        log_warn(f"  ⚠ Could not read {os.path.basename(PINEY_CREEK_ANYTIME_FILE)}: {e}")
        anytime_ideas = []

    per_day: Dict[str, int] = {}
    for event in nearby:
        per_day[event["date"][:10]] = per_day.get(event["date"][:10], 0) + 1
    fillers = []
    for offset in range(PINEY_CREEK_FILL_DAYS):
        if not anytime_ideas:
            break
        day = (now + timedelta(days=offset)).replace(hour=0, minute=0, second=0, microsecond=0)
        if per_day.get(day.strftime('%Y-%m-%d'), 0) >= PINEY_CREEK_MIN_EVENTS_PER_DAY:
            continue
        idea = anytime_ideas[day.toordinal() % len(anytime_ideas)]
        fillers.append({
            "id": create_event_id(idea["title"], day.isoformat(), "Anytime"),
            "title": idea["title"],
            "date": day.isoformat(),
            "all_day": True,
            "location": idea.get("location", ""),
            "description": idea.get("description", ""),
            "source": "",
            "url": idea.get("url", ""),
        })

    return sorted(nearby + fillers, key=lambda e: e["date"])


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
async def main():
    print("=" * 60)
    print("High Country Events Scraper Starting")
    print("=" * 60)

    all_events = []
    scrapers = [
        ("Manual Events",           scrape_manual_events),
        ("High Country Host",       scrape_high_country_host),
        ("Alleghany Chamber",       scrape_alleghany_chamber),
        ("Alleghany Arts Council",  scrape_alleghany_arts),
        ("AmericanTowns Alleghany", scrape_americantowns_alleghany),
        ("AmericanTowns Ashe",      scrape_americantowns_ashe),
        # Dropped 2026-11-07 (broken): Ashe Chamber (parser fails, redundant with Ashe
        # County Arts), Stay Blue Ridge (?ical=1 now returns HTML), Old Barn Winery (404).
        ("High Country Events NC",  scrape_high_country_events_nc),
        ("HappeningNext",           scrape_happeningnext),
        ("Blue Ridge Music NC",     scrape_blue_ridge_music),
        ("Beech Mountain",          scrape_beech_mountain),
        ("High Country Press",      scrape_explore_boone),
        ("Appalachian Theatre",     scrape_appalachian_theatre),
        ("Ashe County Arts",        scrape_ashe_county_arts),
        ("Downtown Boone",          scrape_downtown_boone),
        ("Grandfather Mountain",    scrape_grandfather_mountain),
        ("Boonerang Festival",      scrape_boonerang),
        ("NPS Blue Ridge Pkwy",     scrape_nps_blueridge),
        # Dropped 2026-12-10: Rex Theater (Galax, VA) - too far from Piney Creek.
        ("NC State Parks",          scrape_nc_state_parks),
        ("Eventbrite",              scrape_eventbrite),
    ]

    async with aiohttp.ClientSession() as session:
        for source_name, scraper_func in scrapers:
            try:
                events = await scraper_func(session)
                all_events.extend(events)
                print(f"  → {source_name}: {len(events)} events")
            except Exception as e:
                log_error(f"  ✗ {source_name} failed: {e}")

    junk_count = len(all_events)
    all_events = [e for e in all_events if not is_junk_title(e["title"])]
    junk_removed = junk_count - len(all_events)
    if junk_removed:
        print(f"  ✓ Removed {junk_removed} junk/navigation-link titles (e.g. bare 'Month Year')")

    print("\nDeduplication...")
    original_count = len(all_events)
    all_events = deduplicate_events(all_events)
    removed = original_count - len(all_events)
    print(f"  ✓ Removed {removed} duplicates" if removed else "  ✓ No duplicates found")

    all_events.sort(key=lambda x: x["date"])
    now = datetime.now()
    cutoff = now + timedelta(days=365)
    all_events = [
        e for e in all_events
        if datetime.fromisoformat(e["date"]) >= now - timedelta(hours=2)
        and datetime.fromisoformat(e["date"]) <= cutoff
    ]
    print(f"  • Filtered to {len(all_events)} future events (next 365 days)")

    output = {
        "events": all_events,
        "last_updated": now.isoformat(),
        "total_events": len(all_events),
        "sources": [name for name, _ in scrapers]
    }

    os.makedirs(os.path.dirname(os.path.abspath(OUTPUT_FILE)), exist_ok=True)
    with open(OUTPUT_FILE, "w") as f:
        json.dump(output, f, indent=2)

    write_ics(all_events, ICS_OUTPUT_FILE)

    piney_events = build_piney_creek_events(all_events, now)
    write_ics(piney_events, PINEY_CREEK_ICS_FILE, calendar_name="Things to Do near Piney Creek")

    print(f"\n✓ Saved {len(all_events)} events to high_country_events.json")
    print(f"✓ Saved {len(all_events)} events to high_country_events.ics")
    print(f"✓ Saved {len(piney_events)} events to piney_creek_events.ics")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
