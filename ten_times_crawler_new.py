from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

import httpx
from bs4 import BeautifulSoup
from dotenv import load_dotenv

from generic_mapper import ingest_generic_events_to_eagle
from schemas import GenericAttendeeDict, GenericCompanyDict, GenericMappedEventDict, GenericOccurrenceDict
from ten_minute_mail import TemporaryEmailOtp, TenMinuteMailClient
from util.geocoding import coords_to_text

logger = logging.getLogger(__name__)

load_dotenv(Path(__file__).resolve().parent / ".env")

TEN_TIMES_BASE_URL = "https://10times.com"
TEN_TIMES_DEFAULT_LIST_URL = "https://10times.com/newyork-us/conferences"
TEN_TIMES_AJAX_URL = "https://10times.com/ajax"

EVENT_PATH_RE = re.compile(r"^/(?:e\d[a-z0-9-]*|[a-z0-9][a-z0-9-]{2,})(?:/)?$", re.IGNORECASE)
LISTING_PATH_RE = re.compile(
    r"/(?:conferences|tradeshows|trade-shows|workshops|seminars|events|exhibitions|webinars|summits|meetups)(?:/)?$",
    re.IGNORECASE,
)
LOCATION_PATH_RE = re.compile(r"^/[a-z0-9][a-z0-9-]*-[a-z]{2}(?:/)?$", re.IGNORECASE)
WALL_MARKERS = (
    "quick check",
    "you're human",
    "too many requests",
    "unusual traffic",
    "access denied",
    "account suspended",
    "cf-mitigated",
    "just a moment",
)
LIST_NOISE_MARKERS = (
    "featured events",
    "premium",
    "for partners",
    "advertise",
    "who's in town",
    "explore",
    "recommended",
    "similar events",
    "nearby",
)
EVENT_ROW_SELECTORS = (
    "article",
    "li",
    "tr",
    ".event-card",
    ".event-list-item",
    ".event-item",
    ".event",
    ".card",
    ".row",
    "[class*='event']",
    "[id*='event']",
)


def _headers(referer: Optional[str] = None, cookie: Optional[str] = None) -> Dict[str, str]:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if referer:
        headers["Referer"] = referer
    if cookie:
        headers["Cookie"] = cookie
    return headers


def _ajax_headers(referer: str, cookie: Optional[str] = None) -> Dict[str, str]:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36"
        ),
        "Accept": "*/*",
        "Accept-Encoding": "gzip, deflate, br, zstd",
        "Accept-Language": "en-US,en;q=0.5",
        "Access-Control-Allow-Headers": "Origin,Content-Type,Accept",
        "Priority": "u=1, i",
        "Referer": referer,
        "Sec-CH-UA": '"Brave";v="147", "Not.A/Brand";v="8", "Chromium";v="147"',
        "Sec-CH-UA-Arch": '"x86"',
        "Sec-CH-UA-Bitness": '"64"',
        "Sec-CH-UA-Full-Version-List": '"Brave";v="147.0.0.0", "Not.A/Brand";v="8.0.0.0", "Chromium";v="147.0.0.0"',
        "Sec-CH-UA-Mobile": "?0",
        "Sec-CH-UA-Model": '""',
        "Sec-CH-UA-Platform": '"Linux"',
        "Sec-CH-UA-Platform-Version": '""',
        "Sec-GPC": "1",
        "X-Requested-With": "XMLHttpRequest",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-origin",
    }
    headers["Cookie"] = cookie or (
        'user_profile_url=http://10times.com/profile/duong-le-71953853; _ctuid=5c87ffa6-f4cb-471e-afac-2acef406eb8d; page_visit=1; '
        'g_state={"i_l":0,"i_ll":1784687752922,"i_b":"+VKeHR8HF90khBhlRBCa5bofRuYn7nWDrCwCY8U3QhQ","i_e":{"enable_itp_optimization":24},"i_et":1784687752922,"i_t":1784774119809}; '
        'image_flag=aHR0cHM6Ly9jMS4xMHRpbWVzLmNvbS9pbWcvbm8tcGljLmpwZw%3D%3D; user_token=8xRQfAW0RBj7LPE2sK3DD86ifIIUsIGRzG%2BRVz4JPqw%3D; '
        'user=71954891; user_flag=2; tenT_ip=14.232.161.96; email=g%2A%2A%2A%2A%2A%2A%2A%2A%2A%2A%2A%2A%2A%2A%2A%2Ah%40gonrr.net; '
        'global_user_membership=null; 10T_ping=1#$No#$No#$Returning User Secure; 10T_verify=1; '
        'bannerEventIds_Z3JlZW4=%7B%22upcoming%22%3A%5B3270027%2C3265439%2C3156571%2C2619817%2C3215831%5D%2C%22past%22%3A%5B%5D%7D; '
        'bannerEventIds_Z3JlZW5wb3J0=%7B%22upcoming%22%3A%5B3101717%5D%2C%22past%22%3A%5B101914%2C128221%2C209909%2C307142%5D%7D; '
        'bannerEventIds_bmV3JTIweW9yaw=%7B%22upcoming%22%3A%5B206232%2C853106%2C3263190%2C2852673%2C1239710%5D%2C%22past%22%3A%5B%5D%7D; '
        'show_login_modal=24; to10x_pv=31; defaultPopupList=[]; _ctpuid=3b9efadb-4355-41f2-a78a-d3a2c36dfb56; '
        'cf_clearance=zEOHT1BabUtKh_Z4LJVX5oHHNNWMsAlpHEkjk2e_Zog-1784777256-1.2.1.1-_s_yqjqmJD6UFYh.iDEXSCvQ.lhz69eTT5V1Te99XR7ZPLzmtrSkTuKLjCrqdJCt6IUWotxFkCA9DN4XuN8zix7by69OA.jVsrcUvQjVf6l4VqyiA2wf8tQGUYpg5D2zmr7T8bXKL_ht8I4LsopeKfYvSmwv3wohekAeqHjCha6R9p0kcPMYGPeCw8pYrr9h8IxqaimZJs.XmqrHqhAjfjgJ0h.3ULATmfDTbeu.2z7DU8QkWUgQOaIwR_dIescsIuSkoPNujmGkq2yK_1MAJdDzcfqTviF2XwdYaWd1wZVaGqyA.gqSykbIlUWgPH5FtCfTA0ThHPERs_xZgGxqdDXz1VZZ8SExOvwuX7g.HqvNNMxyi29Mbj2YsLRaOrW1LQApf6_KM0nGyjoZu4B5_K4aQcryDWhKNMXF7urF53RI3KU_MMtkxzW_kudvg1poEfRvq5eFSD9UtiIdW4DZiA'
    )
    return headers


def _looks_like_tentimes_content(html: str, soup: BeautifulSoup) -> bool:
    if soup.select_one("tr.event-card, .event-card"):
        return True
    page_text = _clean_text(soup.get_text(" ", strip=True)) or ""
    if re.search(r"\bConferences in\b", page_text, re.I) and re.search(r"\bEvents\b", page_text, re.I):
        return True
    meta_description = soup.find("meta", attrs={"name": "description"})
    description = (meta_description.get("content") or "") if meta_description else ""
    return bool(re.search(r"\bfind and compare\b.*\bconferences\b", description, re.I))


def _wall_reason(html: str) -> Optional[str]:
    soup = BeautifulSoup(html or "", "html.parser")
    if _looks_like_tentimes_content(html or "", soup):
        return None
    title_node = soup.find("title")
    title = _clean_text(title_node.get_text(" ", strip=True)) if title_node else ""
    body_text = _clean_text((soup.body or soup).get_text(" ", strip=True)) or ""
    challenge_text = f"{title} {body_text[:2000]}".lower()
    if "cf-mitigated" in (html or "").lower():
        return "cf_mitigated"
    for marker in WALL_MARKERS:
        if marker in challenge_text:
            return marker.replace(" ", "_")
    if re.search(r"\b(?:verify|checking)\s+(?:you are|that you are|your browser)\s+human\b", challenge_text, re.I):
        return "human_verification"
    return None


def _is_wall_html(html: str) -> bool:
    return _wall_reason(html) is not None


def _clean_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip()
    return text or None


def _text_lines(scope: Any) -> List[str]:
    return [
        _clean_text(line) or ""
        for line in scope.get_text("\n", strip=True).splitlines()
        if _clean_text(line)
    ]


def _has_date_text(text: str) -> bool:
    return bool(
        re.search(r"\b\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4}\b", text)
        or re.search(r"\b\d{1,2}\s*[-–]\s*(?:\d{1,2}\s+)?[A-Za-z]{3,9}\s+\d{4}\b", text)
        or re.search(r"\b(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun),?\s+\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4}\b", text, re.I)
    )


def _looks_like_event_title(title: Optional[str]) -> bool:
    if not title:
        return False
    if len(title) < 6 or len(title) > 180:
        return False
    if re.search(r"^events\s+in\s+", title, re.I):
        return False
    if re.search(r"^(share|follow|interested|bookmark|view|more|explore|premium|members?)$", title, re.I):
        return False
    return bool(re.search(r"[A-Za-z]", title))


def _clean_url(url: str, base_url: str = TEN_TIMES_BASE_URL) -> str:
    parsed = urlparse(urljoin(base_url, url))
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"


def _normalize_event_url(url: str) -> Optional[str]:
    parsed = urlparse(urljoin(TEN_TIMES_BASE_URL, url))
    if parsed.netloc and parsed.netloc.lower() not in {"10times.com", "www.10times.com"}:
        return None
    if LISTING_PATH_RE.search(parsed.path) or LOCATION_PATH_RE.match(parsed.path):
        return None
    if not EVENT_PATH_RE.match(parsed.path):
        return None
    return f"https://10times.com{parsed.path}"


def _parse_date_piece(day: str, month: str, year: str) -> Optional[str]:
    for fmt in ("%d %b %Y", "%d %B %Y"):
        try:
            return datetime.strptime(f"{day} {month} {year}", fmt).date().isoformat()
        except ValueError:
            continue
    return None


def _parse_date_range(text: Optional[str]) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    display = _clean_text(text)
    if not display:
        return None, None, None

    compact = re.sub(
        r"\b(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)(?:day)?\b,?\s*",
        "",
        display,
        flags=re.IGNORECASE,
    )

    full_matches = re.findall(r"(\d{1,2})\s+([A-Za-z]{3,9})\s+(\d{4})", compact)
    if len(full_matches) >= 2:
        start = _parse_date_piece(*full_matches[0])
        end = _parse_date_piece(*full_matches[-1])
        return start, end, display
    if len(full_matches) == 1:
        end_day, end_month, end_year = full_matches[0]
        end = _parse_date_piece(end_day, end_month, end_year)
        range_match = re.search(r"(\d{1,2})\s*-\s*\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4}", compact)
        if range_match:
            start = _parse_date_piece(range_match.group(1), end_month, end_year)
            return start, end, display
        return end, end, display

    return None, None, display


def _parse_distance_miles(text: str) -> Optional[float]:
    match = re.search(r"(\d+(?:\.\d+)?)\s*Miles?\s+from", text, re.I)
    if not match:
        return None
    try:
        return float(match.group(1))
    except ValueError:
        return None


def _parse_attendance(text: str) -> Optional[int]:
    patterns = (
        r"(\d[\d,]*)\s+(?:Visitors|Attendees|Delegates|Members|Participants)",
        r"Estimated\s+(?:Turnout|Attendance)\s*:?\s*(\d[\d,]*)",
    )
    for pattern in patterns:
        match = re.search(pattern, text, re.I)
        if match:
            try:
                return int(match.group(1).replace(",", ""))
            except ValueError:
                return None
    return None


def _parse_city_country(location_text: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    if not location_text:
        return None, None
    text = _clean_text(location_text)
    if not text:
        return None, None
    parts = [part.strip() for part in re.split(r",|\|", text) if part.strip()]
    if len(parts) >= 2:
        return parts[0], parts[-1]
    if re.search(r"\bUSA?\b|United States", text, re.I):
        return text, "US"
    return text, None


def _looks_like_location_line(line: Optional[str]) -> bool:
    if not line:
        return False
    text = _clean_text(line) or ""
    if not text or len(text) > 80:
        return False
    if re.search(r"^events\s+in\s+", text, re.I):
        return False
    if _has_date_text(text):
        return False
    if re.search(r"Interested|Share|Follow|Premium|Members|Visitors|Speakers|Exhibitors|Miles from", text, re.I):
        return False
    if re.search(r"\b(?:Conference|Symposium|Summit|Festival|Expo|Workshop|Congress|Colloquium|Meeting)\b", text, re.I):
        return False
    return bool(re.search(r"[A-Za-z]", text))


def _extract_date_line(scope: Any) -> Optional[str]:
    for line in _text_lines(scope):
        if _has_date_text(line):
            return line
    text = _clean_text(scope.get_text(" ", strip=True)) or ""
    match = re.search(
        r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)?,?\s*\d{1,2}(?:\s*[-–]\s*\d{1,2})?\s+[A-Za-z]{3,9}\s+\d{4}",
        text,
        re.I,
    )
    return _clean_text(match.group(0)) if match else None


def _extract_location_from_scope(scope: Any, title: str, date_line: Optional[str]) -> Optional[str]:
    lines = _text_lines(scope)
    for index, line in enumerate(lines):
        if line == title:
            for candidate in lines[index + 1 : index + 4]:
                if candidate == date_line:
                    continue
                if _looks_like_location_line(candidate):
                    return candidate

    for line in lines:
        if line == title or line == date_line:
            continue
        if re.search(r"Interested|Share|Follow|Premium|Members|Visitors|Speakers|Exhibitors", line, re.I):
            continue
        if _has_date_text(line):
            continue
        if _looks_like_location_line(line) and ("," in line or re.search(r"\b(?:USA?|United States|York|City|Center|Hotel|Hall|Newark|Jersey)\b", line, re.I)):
            return line

    text = _clean_text(scope.get_text(" ", strip=True)) or ""
    distance_match = re.search(
        r"\d+(?:\.\d+)?\s*Miles?\s+from\s+([A-Za-z][A-Za-z .'-]{1,60}?)(?=\s+(?:The|This|A|An|Featuring|It|Education|Business|Power|Interested|$))",
        text,
        re.I,
    )
    if distance_match:
        return _clean_text(distance_match.group(1))
    return None


def _distance_text(text: str) -> Optional[str]:
    match = re.search(
        r"\d+(?:\.\d+)?\s*Miles?\s+from\s+[A-Za-z][A-Za-z .'-]{1,60}?(?=\s+(?:The|This|A|An|Featuring|It|Education|Business|Power|Interested|$))",
        text,
        re.I,
    )
    return _clean_text(match.group(0)) if match else None


def _extract_description(scope: Any, title: str, date_line: Optional[str], location_text: Optional[str]) -> Optional[str]:
    lines: List[str] = []
    for line in _text_lines(scope):
        if line in {title, date_line, location_text}:
            continue
        if re.search(r"^(Interested|Share|Follow|Premium|Members?|Visitors?|Speakers?|Exhibitors?)\b", line, re.I):
            continue
        if _has_date_text(line):
            continue
        if len(line) >= 40:
            lines.append(line)
    if lines:
        return _clean_text(" ".join(lines))[:1200]
    text = _clean_text(scope.get_text(" ", strip=True)) or ""
    for value in (title, date_line, location_text):
        if value:
            text = text.replace(value, " ")
    return (_clean_text(text) or "")[:1200] or None


def _extract_json_ld_events(html: str, source_url: str) -> List[Dict[str, Any]]:
    soup = BeautifulSoup(html or "", "html.parser")
    events: List[Dict[str, Any]] = []
    for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw = script.string or script.get_text()
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except Exception:
            continue
        queue = parsed if isinstance(parsed, list) else [parsed]
        for item in queue:
            if isinstance(item, dict) and item.get("@graph"):
                queue.extend(item["@graph"])
                continue
            types = item.get("@type") if isinstance(item, dict) else None
            type_values = types if isinstance(types, list) else [types]
            if any(str(value).lower() == "event" for value in type_values):
                event = dict(item)
                event.setdefault("url", source_url)
                event.setdefault("sourceUrl", source_url)
                events.append(event)
    return events


def _first_string(*values: Any) -> Optional[str]:
    for value in values:
        if isinstance(value, list):
            nested = _first_string(*value)
            if nested:
                return nested
            continue
        if isinstance(value, dict):
            continue
        text = _clean_text(value)
        if text:
            return text
    return None


def _image_url(value: Any) -> Optional[str]:
    if isinstance(value, str):
        return _clean_url(value)
    if isinstance(value, list):
        for item in value:
            url = _image_url(item)
            if url:
                return url
    if isinstance(value, dict):
        return _first_string(value.get("url"), value.get("contentUrl"))
    return None


def _json_ld_to_event(raw_event: Dict[str, Any], source_url: str) -> Dict[str, Any]:
    location = raw_event.get("location") if isinstance(raw_event.get("location"), dict) else {}
    address = location.get("address") if isinstance(location.get("address"), dict) else {}
    organizer = raw_event.get("organizer") if isinstance(raw_event.get("organizer"), dict) else {}
    city = _first_string(address.get("addressLocality"))
    country = _first_string(address.get("addressCountry"))
    occurrence = {
        "locationText": _first_string(location.get("name"), address.get("streetAddress")),
        "venueName": _first_string(location.get("name")),
        "streetAddress": _first_string(address.get("streetAddress")),
        "city": city,
        "region": _first_string(address.get("addressRegion")),
        "postalCode": _first_string(address.get("postalCode")),
        "country": country,
        "latitude": location.get("latitude") or raw_event.get("latitude"),
        "longitude": location.get("longitude") or raw_event.get("longitude"),
        "expectedAttendance": _parse_attendance(json.dumps(raw_event, default=str)),
    }
    occurrence = {key: value for key, value in occurrence.items() if value not in (None, "", [], {})}
    return {
        "name": _first_string(raw_event.get("name"), raw_event.get("headline")) or "Unknown 10times Event",
        "url": source_url,
        "sourceUrl": source_url,
        "sourceProvider": "10times",
        "eventType": _first_string(raw_event.get("eventType"), raw_event.get("@type")) or "Conference",
        "startDate": _first_string(raw_event.get("startDate")),
        "endDate": _first_string(raw_event.get("endDate"), raw_event.get("startDate")),
        "city": city,
        "country": country,
        "description": _first_string(raw_event.get("description")),
        "organizerName": _first_string(organizer.get("name"), raw_event.get("organizerName")),
        "organizerWebsite": _first_string(organizer.get("url")),
        "eventImageUrl": _image_url(raw_event.get("image")),
        "expectedAttendance": occurrence.get("expectedAttendance"),
        "occurrence": occurrence,
        "metadata": {
            "source": "10times",
            "jsonLd": raw_event,
        },
    }


def _read_meta(soup: BeautifulSoup, *names: str) -> Optional[str]:
    for name in names:
        node = soup.find("meta", attrs={"property": name}) or soup.find("meta", attrs={"name": name})
        if node and node.get("content"):
            return _clean_text(node.get("content"))
    return None


def _img_candidate_url(img: Any) -> Optional[str]:
    for attr in ("data-src", "data-original", "data-lazy", "src"):
        value = img.get(attr)
        if value:
            text = str(value)
            if text.startswith(("/upload/event/", "/images/event/")):
                text = f"https://img.10times.com{text}"
            cleaned = _clean_url(text)
            parsed = urlparse(cleaned)
            if parsed.path.startswith(("/upload/event/", "/images/event/")):
                return f"https://img.10times.com{parsed.path}"
            return cleaned
    return None


def _is_bad_event_image_url(url: str) -> bool:
    lowered = (url or "").lower()
    return any(
        marker in lowered
        for marker in (
            "/images/default",
            "usr-image-default",
            "userimages/",
            "user_pic",
            "/company/",
            "/industry/",
            "banner_",
            "gif_banner",
            "bootlogo",
            "favicon",
            "icons/",
            "google",
            "booking",
            "bstatic",
            "pxf.io",
        )
    )


def _extract_event_images(soup: BeautifulSoup) -> List[str]:
    gallery_urls: List[str] = []
    for img in soup.find_all("img"):
        url = _img_candidate_url(img)
        if not url or _is_bad_event_image_url(url):
            continue
        class_text = " ".join(img.get("class") or []).lower()
        alt_text = str(img.get("alt") or "").lower()
        lowered = url.lower()
        if "/upload/event/" in lowered and (
            "gallery" in alt_text
            or "photos-tumbnail" in class_text
            or "hz-lazzy" in class_text
        ):
            gallery_urls.append(url)
    return list(dict.fromkeys(gallery_urls))


def _extract_preferred_event_image(soup: BeautifulSoup) -> Optional[str]:
    gallery_urls = _extract_event_images(soup)
    logo_urls: List[str] = []
    for img in soup.find_all("img"):
        url = _img_candidate_url(img)
        if not url or _is_bad_event_image_url(url):
            continue
        alt_text = str(img.get("alt") or "").lower()
        lowered = url.lower()
        if "eventlogo" in lowered or "/images/event/" in lowered or alt_text == "event logo":
            logo_urls.append(url)
    for candidates in (gallery_urls, logo_urls):
        if candidates:
            return candidates[0]
    return None


def _main_detail_region(soup: BeautifulSoup) -> Any:
    h1 = soup.find("h1")
    if h1:
        current = h1
        best = h1.parent or h1
        for _ in range(8):
            parent = getattr(current, "parent", None)
            if not parent:
                break
            text = _clean_text(parent.get_text(" ", strip=True)) or ""
            if len(text) > 8000:
                break
            if not _is_noisy_scope(parent):
                best = parent
            current = parent
        return best
    return soup.select_one("main") or soup.select_one(".content") or soup


async def _fetch_direct(client: httpx.AsyncClient, url: str, *, referer: Optional[str], cookie: Optional[str]) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
    try:
        response = await client.get(url, headers=_headers(referer=referer, cookie=cookie), follow_redirects=True)
        text = response.text
        if response.status_code >= 400:
            return None, {"url": url, "reason": f"http_status:{response.status_code}", "body_preview": text[:300]}
        if _is_wall_html(text):
            return None, {"url": url, "reason": "human_check_or_captcha_wall", "body_preview": _clean_text(text[:500])}
        return text, None
    except Exception as error:
        return None, {"url": url, "reason": "direct_fetch_exception", "error": str(error)}


def _is_noisy_scope(scope: Any) -> bool:
    text = (_clean_text(scope.get_text(" ", strip=True)) or "").lower()
    class_id = " ".join(
        str(value)
        for value in [
            scope.get("id"),
            " ".join(scope.get("class") or []),
            scope.parent.get("id") if getattr(scope, "parent", None) else None,
            " ".join(scope.parent.get("class") or []) if getattr(scope, "parent", None) else None,
        ]
        if value
    ).lower()
    if any(marker in class_id for marker in ("sidebar", "right", "premium", "featured", "sponsor", "ad-")):
        return True
    if any(marker in text[:220] for marker in LIST_NOISE_MARKERS):
        return True
    return False


def _event_card_scope(anchor: Any) -> Optional[Any]:
    title = _clean_text(anchor.get_text(" ", strip=True))
    if not _looks_like_event_title(title):
        return None

    best = None
    current = anchor
    for _ in range(8):
        parent = getattr(current, "parent", None)
        if not parent:
            break
        text = _clean_text(parent.get_text(" ", strip=True)) or ""
        if len(text) > 3500:
            break
        if _is_noisy_scope(parent):
            return None
        if _has_date_text(text) and title in text:
            best = parent
            if parent.name in {"article", "li", "tr"}:
                break
            classes = " ".join(parent.get("class") or [])
            if re.search(r"\b(event|card|row|item|listing)\b", classes, re.I):
                break
        current = parent

    if best is not None:
        return best

    for selector in EVENT_ROW_SELECTORS:
        scope = anchor.find_parent(selector)
        if not scope:
            continue
        text = _clean_text(scope.get_text(" ", strip=True)) or ""
        if title in text and _has_date_text(text) and not _is_noisy_scope(scope):
            return scope
    return None


def _extract_categories(scope: Any) -> List[str]:
    categories: List[str] = []
    nodes = scope.select("span.bg-light a, span.bg-light, .label, .tag")
    if not nodes:
        nodes = scope.select(".badge, .label, .tag, small")
    for node in nodes:
        text = _clean_text(node.get_text(" ", strip=True))
        if not text:
            continue
        if len(text) <= 45 and not re.search(r"\d{4}|Miles|Members|Interested|Premium|Share|Follow|^\d+(?:\.\d+)?$|^USA?$", text, re.I):
            categories.append(text)
    return list(dict.fromkeys(categories))[:8]


def _extract_event_url_from_card(scope: Any) -> Optional[str]:
    for node in scope.select("[onclick], [oncontextmenu], [data-url]"):
        for attr in ("data-url", "onclick", "oncontextmenu"):
            raw = node.get(attr)
            if not raw:
                continue
            match = re.search(r"https?://(?:www\.)?10times\.com/[a-z0-9][a-z0-9-]*", raw, re.I)
            if match:
                normalized = _normalize_event_url(match.group(0))
                if normalized:
                    return normalized
    for anchor in scope.find_all("a", href=True):
        normalized = _normalize_event_url(anchor.get("href", ""))
        if normalized:
            return normalized
    return None


def _extract_title_from_card(scope: Any) -> Optional[str]:
    for selector in ("h2 .d-block", "h2", "[data-ga-label] .d-block", "[data-name]"):
        node = scope.select_one(selector)
        if not node:
            continue
        text = node.get("data-name") if node.has_attr("data-name") else node.get_text(" ", strip=True)
        title = _clean_text(text)
        if _looks_like_event_title(title):
            return title
    return None


def _extract_venue_from_card(scope: Any) -> Optional[str]:
    venue = scope.select_one(".venue")
    if venue:
        text = _clean_text(venue.get_text(" ", strip=True))
        return re.sub(r"\s+,", ",", text) if text else None
    return None


def _extract_description_from_card(scope: Any) -> Optional[str]:
    for node in scope.select(".text-wrap.text-break, td.col-12.mt-3 div"):
        text = _clean_text(node.get_text(" ", strip=True))
        if text and len(text) >= 40 and not re.search(r"Interested|Share|Follow", text, re.I):
            return text[:1200]
    return None


def _parse_event_card(scope: Any, list_url: str) -> Optional[Dict[str, Any]]:
    source_url = _extract_event_url_from_card(scope)
    title = _extract_title_from_card(scope)
    if not source_url or not title:
        return None

    text = _clean_text(scope.get_text(" ", strip=True)) or ""
    date_node = scope.select_one("[data-start-date]")
    date_line = _clean_text(date_node.get_text(" ", strip=True)) if date_node else _extract_date_line(scope)
    start_at = date_node.get("data-start-date").replace("/", "-") if date_node and date_node.get("data-start-date") else None
    end_at = date_node.get("data-end-date").replace("/", "-") if date_node and date_node.get("data-end-date") else None
    if not start_at:
        start_at, end_at, _display = _parse_date_range(date_line or text[:140])
    else:
        _display = date_line

    location_text = _extract_venue_from_card(scope) or _extract_location_from_scope(scope, title, date_line)
    city, country = _parse_city_country(location_text)
    description = _extract_description_from_card(scope) or _extract_description(scope, title, date_line, location_text)
    expected_attendance = _parse_attendance(text)
    distance_text = _distance_text(text)

    return {
        "name": title,
        "url": source_url,
        "sourceUrl": source_url,
        "sourceProvider": "10times",
        "eventType": "Conference",
        "startDate": start_at,
        "endDate": end_at or start_at,
        "locationText": location_text,
        "city": city,
        "country": country or "US",
        "description": description,
        "expectedAttendance": expected_attendance,
        "categories": _extract_categories(scope),
        "displayStartAt": _display,
        "metadata": {
            "source": "10times",
            "listUrl": list_url,
            "cardText": text[:2000],
            "distanceMiles": _parse_distance_miles(text),
            "distanceText": distance_text,
            "eventId": re.search(r"event_(\d+)", " ".join(scope.get("class") or "")).group(1)
            if re.search(r"event_(\d+)", " ".join(scope.get("class") or ""))
            else None,
        },
    }


def _extract_main_event_region(soup: BeautifulSoup) -> Any:
    candidates = []
    for selector in (
        "main",
        "#events",
        "#event-list",
        ".event-list",
        ".events-list",
        ".listing",
        ".content",
        ".col-md-8",
        ".col-lg-8",
        ".col-sm-8",
        "body",
    ):
        for node in soup.select(selector):
            links = [
                link
                for link in node.find_all("a", href=True)
                if _normalize_event_url(link.get("href", ""))
                and _looks_like_event_title(_clean_text(link.get_text(" ", strip=True)))
            ]
            text = _clean_text(node.get_text(" ", strip=True)) or ""
            if links and _has_date_text(text):
                candidates.append((len(links), len(text), node))
    if not candidates:
        return soup
    candidates.sort(key=lambda item: (item[0], -item[1]), reverse=True)
    return candidates[0][2]


def _parse_list_events(html: str, list_url: str) -> Tuple[List[Dict[str, Any]], List[str]]:
    soup = BeautifulSoup(html or "", "html.parser")
    events: List[Dict[str, Any]] = []
    detail_urls: List[str] = []
    seen: set[str] = set()
    region = _extract_main_event_region(soup)

    for scope in region.select("tr.event-card, .event-card"):
        event = _parse_event_card(scope, list_url)
        if not event:
            continue
        source_url = event.get("sourceUrl")
        if not source_url or source_url in seen:
            continue
        seen.add(source_url)
        detail_urls.append(source_url)
        events.append(event)

    if events:
        return events, detail_urls

    for anchor in region.find_all("a", href=True):
        source_url = _normalize_event_url(anchor["href"])
        title = _clean_text(anchor.get_text(" ", strip=True))
        if not source_url or not _looks_like_event_title(title):
            continue
        if source_url in seen:
            continue

        scope = _event_card_scope(anchor)
        if scope is None:
            continue

        text = _clean_text(scope.get_text(" ", strip=True)) or ""
        if _is_noisy_scope(scope):
            continue
        seen.add(source_url)
        detail_urls.append(source_url)

        date_line = _extract_date_line(scope)
        start_at, end_at, display_date = _parse_date_range(date_line or text[:140])
        location_text = _extract_location_from_scope(scope, title or "", date_line)
        city, country = _parse_city_country(location_text)
        distance_miles = _parse_distance_miles(text)
        expected_attendance = _parse_attendance(text)
        description = _extract_description(scope, title or "", date_line, location_text)
        distance_text = _distance_text(text)

        events.append(
            {
                "name": title,
                "url": source_url,
                "sourceUrl": source_url,
                "sourceProvider": "10times",
                "eventType": "Conference",
                "startDate": start_at,
                "endDate": end_at or start_at,
                "locationText": location_text,
                "city": city,
                "country": country or "US",
                "description": description,
                "expectedAttendance": expected_attendance,
                "categories": _extract_categories(scope),
                "displayStartAt": display_date,
                "metadata": {
                    "source": "10times",
                    "listUrl": list_url,
                    "cardText": text[:2000],
                    "distanceMiles": distance_miles,
                    "distanceText": distance_text,
                },
            }
        )
    return events, detail_urls


def _extract_listing_pagination_ids(html: str) -> Tuple[List[str], List[str]]:
    soup = BeautifulSoup(html or "", "html.parser")
    event_ids: List[str] = []
    org_ids: List[str] = []

    for node in soup.select("[data-id][data-org], tr.event-card, .event-card"):
        data_id = node.get("data-id")
        data_org = node.get("data-org")
        if data_id and str(data_id).isdigit():
            event_ids.append(str(data_id))
        if data_org and str(data_org).isdigit():
            org_ids.append(str(data_org))

        for child in node.select("[data-id][data-org]"):
            child_id = child.get("data-id")
            child_org = child.get("data-org")
            if child_id and str(child_id).isdigit():
                event_ids.append(str(child_id))
            if child_org and str(child_org).isdigit():
                org_ids.append(str(child_org))

        classes = " ".join(node.get("class") or [])
        for event_id in re.findall(r"event_(\d+)", classes):
            event_ids.append(event_id)

    return list(dict.fromkeys(org_ids))[:60], list(dict.fromkeys(event_ids))[:60]


def _build_listing_ajax_url(list_url: str, page: int, html: str) -> Optional[str]:
    org_ids, event_ids = _extract_listing_pagination_ids(html)
    if not event_ids:
        return None

    parsed = urlparse(list_url)
    query = {
        "ajax": "2",
        "page": str(page),
        "f_e": ",".join(event_ids),
        "listing_pagination": "1",
    }
    if org_ids:
        query["f_c"] = ",".join(org_ids)
    return f"https://10times.com{parsed.path}?{urlencode(query)}"


def _merge_event(base: Dict[str, Any], detail: Dict[str, Any]) -> Dict[str, Any]:
    merged = {**base}
    for key, value in detail.items():
        if value not in (None, "", [], {}):
            if key == "occurrence" and isinstance(value, dict):
                merged[key] = {**(base.get("occurrence") or {}), **value}
                merged[key] = {k: v for k, v in merged[key].items() if v not in (None, "", [], {})}
            else:
                merged[key] = value
    metadata = {**(base.get("metadata") or {}), **(detail.get("metadata") or {})}
    if metadata:
        merged["metadata"] = metadata
    return merged


def _parse_detail_event(html: str, source_url: str) -> Dict[str, Any]:
    soup = BeautifulSoup(html or "", "html.parser")
    json_ld_events = _extract_json_ld_events(html, source_url)
    if json_ld_events:
        event = _json_ld_to_event(json_ld_events[0], source_url)
        event_images = _extract_event_images(soup)
        preferred_image = _extract_preferred_event_image(soup)
        if preferred_image:
            event["eventImageUrl"] = preferred_image
        else:
            event.pop("eventImageUrl", None)
        if event_images:
            event["eventImages"] = event_images
        return event

    region = _main_detail_region(soup)
    title = _clean_text((region.find("h1") or soup.find("h1") or soup.find("title") or region).get_text(" ", strip=True))
    text = _clean_text(region.get_text(" ", strip=True)) or ""
    date_line = _extract_date_line(region)
    start_at, end_at, display_date = _parse_date_range(date_line or text[:500])
    description = _read_meta(soup, "description", "og:description") or _extract_description(region, title or "", date_line, None)
    image_url = _extract_preferred_event_image(soup)
    event_images = _extract_event_images(soup)
    expected_attendance = _parse_attendance(text)
    location_text = _extract_location_from_scope(region, title or "", date_line)
    city, country = _parse_city_country(location_text)
    event_type = None
    for category in _extract_categories(region):
        if re.search(r"conference|trade show|expo|workshop|convention|seminar|training", category, re.I):
            event_type = category
            break

    return {
        "name": title,
        "url": source_url,
        "sourceUrl": source_url,
        "sourceProvider": "10times",
        "eventType": event_type or "Conference",
        "startDate": start_at,
        "endDate": end_at or start_at,
        "city": city,
        "country": country,
        "description": _clean_text(description) or text[:1200],
        "eventImageUrl": image_url,
        "eventImages": event_images,
        "expectedAttendance": expected_attendance,
        "categories": _extract_categories(region),
        "occurrence": {
            key: value
            for key, value in {
                "locationText": location_text,
                "city": city,
                "country": country,
                "expectedAttendance": expected_attendance,
            }.items()
            if value not in (None, "", [], {})
        },
        "metadata": {
            "source": "10times",
            "displayStartAt": display_date,
            "detailText": text[:3000],
        },
    }


def _first_string(*values: Any) -> Optional[str]:
    for value in values:
        if isinstance(value, str) and value.strip():
            return value.strip()
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return str(value)
    return None


def _first_float(*values: Any) -> Optional[float]:
    for value in values:
        try:
            if value is not None and str(value).strip() != "":
                return float(value)
        except (TypeError, ValueError):
            continue
    return None


def _map_10times_event_to_generic(raw_event: Dict[str, Any]) -> Optional[GenericMappedEventDict]:
    name = _first_string(raw_event.get("name"), raw_event.get("title"))
    if not name:
        return None

    location = raw_event.get("location") if isinstance(raw_event.get("location"), dict) else {}
    address = location.get("address") if isinstance(location.get("address"), dict) else {}
    raw_occurrence = raw_event.get("occurrence") if isinstance(raw_event.get("occurrence"), dict) else {}
    organizer = raw_event.get("organizer") if isinstance(raw_event.get("organizer"), dict) else {}
    enriched = raw_event.get("enriched_details") if isinstance(raw_event.get("enriched_details"), dict) else {}

    city = _first_string(
        address.get("addressLocality"),
        raw_event.get("city"),
        raw_event.get("locationText"),
    )
    country = _first_string(address.get("addressCountry"), raw_event.get("country"))
    venue_name = _first_string(location.get("name"), raw_event.get("venueName"), raw_occurrence.get("venueName"), enriched.get("venue_name"))
    street_address = _first_string(address.get("streetAddress"), raw_occurrence.get("streetAddress"), enriched.get("venue_address"))

    speakers = enriched.get("speakers") if isinstance(enriched.get("speakers"), list) else []
    attendees: List[GenericAttendeeDict] = []
    for speaker in speakers:
        if not isinstance(speaker, dict):
            continue
        speaker_name = _first_string(speaker.get("name"))
        if not speaker_name:
            continue
        attendees.append(
            {
                "fullName": speaker_name,
                "title": _first_string(speaker.get("role")),
                "linkedInUrl": _first_string(speaker.get("linkedin")),
                "relationshipType": "SPEAKER",
                "metadataJson": {"sourceProvider": "10times", "speaker": speaker},
            }
        )

    sponsors = enriched.get("sponsors") if isinstance(enriched.get("sponsors"), list) else []
    companies: List[GenericCompanyDict] = []
    exhibitors = enriched.get("exhibitors") if isinstance(enriched.get("exhibitors"), list) else []
    for sponsor in [*sponsors, *exhibitors]:
        if not isinstance(sponsor, dict):
            continue
        sponsor_name = _first_string(sponsor.get("name"))
        if not sponsor_name:
            continue
        relationship = _first_string(
            sponsor.get("relationshipType"),
            sponsor.get("tier"),
            "Exhibitor" if sponsor in exhibitors else "Sponsor",
        )
        companies.append(
            {
                "name": sponsor_name,
                "websiteUrl": _first_string(sponsor.get("website")),
                "relationshipType": relationship,
                "metadataJson": {"sourceProvider": "10times", "sponsor": sponsor},
            }
        )

    occurrence: GenericOccurrenceDict = {
        "locationText": _first_string(raw_event.get("locationText"), raw_occurrence.get("locationText"), venue_name, street_address, city),
        "latitude": _first_float(location.get("latitude"), raw_event.get("latitude"), raw_occurrence.get("latitude"), enriched.get("latitude")),
        "longitude": _first_float(location.get("longitude"), raw_event.get("longitude"), raw_occurrence.get("longitude"), enriched.get("longitude")),
        "venueName": venue_name,
        "streetAddress": street_address,
        "city": city,
        "region": _first_string(address.get("addressRegion")),
        "postalCode": _first_string(address.get("postalCode")),
        "country": country,
        "timezone": _first_string(raw_event.get("timezone")),
    }
    occurrence = {key: value for key, value in occurrence.items() if value not in (None, "", [], {})}  # type: ignore

    categories = raw_event.get("categories") if isinstance(raw_event.get("categories"), list) else raw_event.get("keywords")
    if isinstance(categories, list):
        category_values = [str(item).strip() for item in categories if str(item).strip()]
        category_values = list(dict.fromkeys(category_values))
        category = ", ".join(category_values) if category_values else None
    else:
        category = _first_string(categories)

    metadata = {
        "sourceProvider": "10times",
        "source": "10times",
        "eventImages": raw_event.get("eventImages") if isinstance(raw_event.get("eventImages"), list) else None,
    }
    metadata = {key: value for key, value in metadata.items() if value not in (None, "", [], {})}

    event: GenericMappedEventDict = {
        "name": name,
        "sourceUrl": _first_string(raw_event.get("sourceUrl"), raw_event.get("url")),
        "startAt": _first_string(raw_event.get("startAt"), raw_event.get("startDate")),
        "endAt": _first_string(raw_event.get("endAt"), raw_event.get("endDate")),
        "city": city,
        "country": country,
        "eventType": _first_string(raw_event.get("eventType"), category, "Conference"),
        "category": category,
        "organizerName": _first_string(organizer.get("name"), raw_event.get("organizerName")),
        "organizerWebsite": _first_string(organizer.get("url"), raw_event.get("organizerWebsite")),
        "eventImageUrl": _first_string(raw_event.get("image"), raw_event.get("eventImageUrl")),
        "industry": category,
        "description": _clean_text(raw_event.get("description")),
        "sourceProvider": "10times",
        "attendees": attendees,
        "companies": companies,
        "occurrence": occurrence,
        "metadataJson": metadata,
    }
    return {key: value for key, value in event.items() if value not in (None, "", [], {})}  # type: ignore


def _dedupe_events(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    deduped: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for event in events:
        key = event.get("sourceUrl") or event.get("url") or event.get("name")
        if not key or key in seen:
            continue
        seen.add(str(key))
        deduped.append(event)
    return deduped


async def _apply_reverse_geocoding(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    cache: Dict[Tuple[float, float], Optional[Dict[str, Any]]] = {}
    async with httpx.AsyncClient() as client:
        for event in events:
            occurrence = event.get("occurrence") if isinstance(event.get("occurrence"), dict) else None
            if not occurrence:
                continue
            lat = _first_float(occurrence.get("latitude"))
            lng = _first_float(occurrence.get("longitude"))
            if lat is None or lng is None:
                continue
            key = (round(lat, 6), round(lng, 6))
            if key not in cache:
                try:
                    cache[key] = await coords_to_text(lat, lng, client=client)
                except Exception as error:
                    logger.info("[10times] reverse_geocode_failed lat=%s lng=%s error=%s", lat, lng, error)
                    cache[key] = None
            location = cache.get(key)
            if not location:
                continue
            formatted = _first_string(location.get("formatted"))
            if formatted:
                occurrence["locationText"] = formatted
            if location.get("road") and not occurrence.get("streetAddress"):
                occurrence["streetAddress"] = location.get("road")
            if location.get("city"):
                occurrence["city"] = location.get("city")
                event["city"] = location.get("city")
            if location.get("state"):
                occurrence["region"] = location.get("state")
            if location.get("postcode"):
                occurrence["postalCode"] = location.get("postcode")
            if location.get("country"):
                occurrence["country"] = location.get("country")
                event["country"] = location.get("country")
    return events


async def crawl_ten_times_events_with_diagnostics(
    *,
    list_url: str = TEN_TIMES_DEFAULT_LIST_URL,
    limit: int = 50,
    pages: int = 1,
    max_pages: int = 100,
    enrich_details: bool = True,
    headless: bool = False,
    refresh_account_on_wall: bool = True,
    cloudflare_manual_wait_seconds: float = 180.0,
    cloudflare_reload_attempts: int = 2,
    cloudflare_reload_wait_seconds: float = 25.0,
    detail_concurrency: int = 3,
) -> Dict[str, Any]:
    return await crawl_ten_times_events_with_playwright_new(
        list_url=list_url,
        limit=limit,
        pages=pages,
        max_pages=max_pages,
        enrich_details=enrich_details,
        headless=headless,
        refresh_account_on_wall=refresh_account_on_wall,
        cloudflare_manual_wait_seconds=cloudflare_manual_wait_seconds,
        cloudflare_reload_attempts=cloudflare_reload_attempts,
        cloudflare_reload_wait_seconds=cloudflare_reload_wait_seconds,
        detail_concurrency=detail_concurrency,
    )


async def ingest_ten_times_events_to_eagle(
    *,
    organization_id: Optional[str],
    workspace_id: Optional[str],
    events: List[Dict[str, Any]],
    parse_failures: Optional[List[Dict[str, Any]]] = None,
    diagnostics: Optional[Dict[str, Any]] = None,
    persist: bool = False,
) -> Dict[str, Any]:
    response = await ingest_generic_events_to_eagle(
        organization_id=organization_id,
        workspace_id=workspace_id,
        events=events,
        source_provider="10times",
        parse_failures=parse_failures,
        persist=persist,
        already_mapped=True,
    )
    response["diagnostics"] = diagnostics or {}
    return response


DEFAULT_COOKIE_PATH = Path(__file__).resolve().parent / ".ten_times_cookies.json"


@dataclass
class TenTimesLoginResult:
    ok: bool
    status_code: int
    url: str
    message: Optional[str]
    cookies: Dict[str, str]
    body_preview: str


@dataclass
class TenTimesTemporaryEmailLoginResult:
    email: str
    email_seconds_left: int
    otp: Optional[str]
    otp_message: Optional[Dict[str, Any]]
    otp_request: TenTimesLoginResult
    verify: Optional[TenTimesLoginResult]
    cookie_header: str
    post_login_url: Optional[str] = None
    event_api_calls: Optional[List[Dict[str, Any]]] = None


class TenTimesSessionClient:
    """
    Direct 10times client that keeps cookies in one httpx session.

    Login flow observed from the browser:
    - request OTP: POST https://10times.com/login with form field email1
    - verify OTP: POST https://10times.com/login with email/userEmail/otp1..otp4/OTP

    10times is behind Cloudflare. If plain HTTP gets the challenge page, call
    bootstrap_cloudflare_cookies() once, then retry the API flow with the saved
    cf_clearance/session cookies.
    """

    def __init__(
        self,
        cookie_path: Path | str = DEFAULT_COOKIE_PATH,
        timeout: float = 45.0,
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        self.cookie_path = Path(cookie_path)
        self._client = httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=True,
            headers={
                **_headers(referer=f"{TEN_TIMES_BASE_URL}/login"),
                "Origin": TEN_TIMES_BASE_URL,
                "Content-Type": "application/x-www-form-urlencoded",
                **(headers or {}),
            },
        )

    async def __aenter__(self) -> "TenTimesSessionClient":
        await self.load_cookies()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def load_cookies(self) -> None:
        return

    async def save_cookies(self) -> None:
        return

    async def clear_cookies(self) -> None:
        self._client.cookies.clear()

    def cookie_header(self) -> str:
        return "; ".join(f"{cookie.name}={cookie.value}" for cookie in self._client.cookies.jar)

    async def bootstrap_cloudflare_cookies(
        self,
        url: str = f"{TEN_TIMES_BASE_URL}/login",
        headless: bool = False,
        wait_seconds: float = 8.0,
    ) -> Dict[str, str]:
        from playwright.async_api import async_playwright

        async with async_playwright() as p:
            browser = await p.chromium.launch(
                headless=headless,
                args=["--disable-blink-features=AutomationControlled"],
            )
            context = await browser.new_context(viewport={"width": 1365, "height": 900})
            page = await context.new_page()
            await page.goto(url, wait_until="domcontentloaded", timeout=90000)
            await _wait_for_cloudflare_challenge_to_clear(page, timeout_seconds=max(wait_seconds, 30.0))
            await page.wait_for_timeout(int(wait_seconds * 1000))
            cookies = await context.cookies(TEN_TIMES_BASE_URL)
            await browser.close()

        for cookie in cookies:
            self._client.cookies.set(
                cookie["name"],
                cookie["value"],
                domain=cookie.get("domain") or "10times.com",
                path=cookie.get("path") or "/",
            )
        await self.save_cookies()
        return {cookie["name"]: cookie["value"] for cookie in cookies}

    async def request_login_otp(self, email: str) -> TenTimesLoginResult:
        response = await self._client.post(
            f"{TEN_TIMES_BASE_URL}/login",
            data={"email1": email},
            headers=_form_headers(referer=f"{TEN_TIMES_BASE_URL}/login"),
        )
        await self.save_cookies()
        return _login_result(response)

    async def verify_login_otp(
        self,
        email: str,
        otp: str,
        city: str = "",
    ) -> TenTimesLoginResult:
        digits = list(str(otp).strip())
        if len(digits) != 4 or not all(digit.isdigit() for digit in digits):
            raise ValueError("10times OTP must be exactly 4 digits")

        response = await self._client.post(
            f"{TEN_TIMES_BASE_URL}/login",
            data={
                "email": email,
                "city": city,
                "userEmail": email,
                "otp1": digits[0],
                "otp2": digits[1],
                "otp3": digits[2],
                "otp4": digits[3],
                "OTP": "".join(digits),
            },
            headers=_form_headers(referer=f"{TEN_TIMES_BASE_URL}/login"),
        )
        await self.save_cookies()
        return _login_result(response)

    async def login_with_otp(
        self,
        email: str,
        otp: str,
        bootstrap_cloudflare: bool = True,
    ) -> Dict[str, Any]:
        otp_request = await self.request_login_otp(email)
        if bootstrap_cloudflare and _looks_blocked(otp_request.body_preview):
            await self.bootstrap_cloudflare_cookies()
            otp_request = await self.request_login_otp(email)

        verify_result = await self.verify_login_otp(email, otp)
        return {
            "otp_request": otp_request.__dict__,
            "verify": verify_result.__dict__,
            "cookie_header": self.cookie_header(),
        }

    async def login_with_temporary_email(
        self,
        mail_client: Optional[TenMinuteMailClient] = None,
        *,
        bootstrap_cloudflare: bool = True,
        force_new_email: bool = True,
        otp_timeout_seconds: float = 90.0,
        otp_poll_interval_seconds: float = 30.0,
    ) -> TenTimesTemporaryEmailLoginResult:
        owns_mail_client = mail_client is None
        mail = mail_client or TenMinuteMailClient(preferred_domain_suffix=".net")

        try:
            if owns_mail_client:
                await mail.__aenter__()

            temporary_email = await mail.get_gmail(force_new=force_new_email)
            otp_request = await self.request_login_otp(temporary_email.address)
            if bootstrap_cloudflare and _looks_blocked(otp_request.body_preview):
                await self.bootstrap_cloudflare_cookies()
                otp_request = await self.request_login_otp(temporary_email.address)

            otp_result = await _wait_for_10times_otp(
                mail,
                timeout_seconds=otp_timeout_seconds,
                poll_interval_seconds=otp_poll_interval_seconds,
            )
            if otp_result is None:
                return TenTimesTemporaryEmailLoginResult(
                    email=temporary_email.address,
                    email_seconds_left=temporary_email.seconds_left,
                    otp=None,
                    otp_message=None,
                    otp_request=otp_request,
                    verify=None,
                    cookie_header=self.cookie_header(),
                )

            verify_result = await self.verify_login_otp(
                temporary_email.address,
                otp_result.otp,
            )
            return TenTimesTemporaryEmailLoginResult(
                email=temporary_email.address,
                email_seconds_left=temporary_email.seconds_left,
                otp=otp_result.otp,
                otp_message=otp_result.message,
                otp_request=otp_request,
                verify=verify_result,
                cookie_header=self.cookie_header(),
            )
        finally:
            if owns_mail_client:
                await mail.__aexit__(None, None, None)

    async def login_with_temporary_email_browser(
        self,
        mail_client: Optional[TenMinuteMailClient] = None,
        *,
        headless: bool = False,
        force_new_email: bool = True,
        otp_timeout_seconds: float = 180.0,
        otp_poll_interval_seconds: float = 30.0,
        post_login_url: str = TEN_TIMES_DEFAULT_LIST_URL,
        listen_event_api: bool = True,
    ) -> TenTimesTemporaryEmailLoginResult:
        from playwright.async_api import async_playwright

        owns_mail_client = mail_client is None
        mail = mail_client or TenMinuteMailClient(preferred_domain_suffix=".net")
        otp_request = TenTimesLoginResult(
            ok=False,
            status_code=0,
            url=f"{TEN_TIMES_BASE_URL}/login",
            message=None,
            cookies={},
            body_preview="",
        )

        try:
            if owns_mail_client:
                await mail.__aenter__()

            temporary_email = await mail.get_gmail(force_new=force_new_email)

            async with async_playwright() as p:
                browser = await p.chromium.launch(
                    headless=headless,
                    args=["--disable-blink-features=AutomationControlled"],
                )
                context = await browser.new_context(viewport={"width": 1365, "height": 900})
                page = await context.new_page()
                event_api_calls: List[Dict[str, Any]] = []
                if listen_event_api:
                    _attach_event_api_listener(page, event_api_calls)

                await page.goto(f"{TEN_TIMES_BASE_URL}/login", wait_until="domcontentloaded", timeout=90000)
                await _wait_for_cloudflare_challenge_to_clear(page, timeout_seconds=45.0)
                await page.wait_for_timeout(4000)
                email_input = page.locator("#valEmail, input[name='email1'], input[placeholder*='Email']").first
                await email_input.fill(temporary_email.address)
                submit = page.locator("#send, input[type=submit][value='Submit']").first
                await submit.click()
                await page.wait_for_timeout(3000)
                otp_request = TenTimesLoginResult(
                    ok="sent a 4 digit OTP" in await page.locator("body").inner_text(),
                    status_code=200,
                    url=page.url,
                    message=_clean_text((await page.locator("body").inner_text())[:500]),
                    cookies={},
                    body_preview=_clean_text((await page.locator("body").inner_text())[:1200]) or "",
                )

                otp_result = await _wait_for_10times_otp(
                    mail,
                    timeout_seconds=otp_timeout_seconds,
                    poll_interval_seconds=otp_poll_interval_seconds,
                )
                if otp_result is None:
                    cookies = await context.cookies(TEN_TIMES_BASE_URL)
                    await self._store_playwright_cookies(cookies)
                    await browser.close()
                    return TenTimesTemporaryEmailLoginResult(
                        email=temporary_email.address,
                        email_seconds_left=temporary_email.seconds_left,
                        otp=None,
                        otp_message=None,
                        otp_request=otp_request,
                        verify=None,
                        cookie_header=self.cookie_header(),
                        post_login_url=page.url,
                        event_api_calls=event_api_calls,
                    )

                digits = list(otp_result.otp)
                for selector, digit in zip(("#otp1", "#otp2", "#otp3", "#otp4"), digits):
                    await page.locator(selector).fill(digit)
                verify_submit = page.locator(
                    "input[type=submit][value*='Verify'], button:has-text('Verify')"
                ).first
                await verify_submit.click()
                await page.wait_for_timeout(6000)

                body_text = await page.locator("body").inner_text()
                post_login_final_url = page.url
                if post_login_url:
                    await page.goto(post_login_url, wait_until="domcontentloaded", timeout=90000)
                    await page.wait_for_timeout(5000)
                    await _scroll_for_event_api(page)
                    post_login_final_url = page.url

                cookies = await context.cookies(TEN_TIMES_BASE_URL)
                await self._store_playwright_cookies(cookies)
                await browser.close()

                verify_result = TenTimesLoginResult(
                    ok="valid login code" not in body_text.lower() and "Please enter your OTP" not in body_text,
                    status_code=200,
                    url=page.url,
                    message=_clean_text(body_text[:500]),
                    cookies={cookie["name"]: cookie["value"] for cookie in cookies},
                    body_preview=_clean_text(body_text[:1200]) or "",
                )
                return TenTimesTemporaryEmailLoginResult(
                    email=temporary_email.address,
                    email_seconds_left=temporary_email.seconds_left,
                    otp=otp_result.otp,
                    otp_message=otp_result.message,
                    otp_request=otp_request,
                    verify=verify_result,
                    cookie_header=self.cookie_header(),
                    post_login_url=post_login_final_url,
                    event_api_calls=event_api_calls,
                )
        finally:
            if owns_mail_client:
                await mail.__aexit__(None, None, None)

    async def _store_playwright_cookies(self, cookies: List[Dict[str, Any]]) -> None:
        for cookie in cookies:
            self._client.cookies.set(
                cookie["name"],
                cookie["value"],
                domain=cookie.get("domain") or "10times.com",
                path=cookie.get("path") or "/",
            )
        await self.save_cookies()

    async def get_html(self, url: str, referer: Optional[str] = None) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
        try:
            response = await self._client.get(
                url,
                headers=_headers(referer=referer or TEN_TIMES_BASE_URL),
            )
            text = response.text
            await self.save_cookies()
            if response.status_code >= 400:
                return None, {
                    "url": url,
                    "reason": f"http_status:{response.status_code}",
                    "body_preview": text[:500],
                }
            if _is_wall_html(text):
                return None, {
                    "url": url,
                    "reason": "human_check_or_captcha_wall",
                    "body_preview": _clean_text(text[:500]),
                }
            if _looks_like_10times_limit_wall(text):
                return None, {
                    "url": url,
                    "reason": "daily_limit_wall",
                    "body_preview": _clean_text(text[:500]),
                }
            return text, None
        except Exception as error:
            return None, {"url": url, "reason": "direct_fetch_exception", "error": str(error)}

    async def get_listing_ajax_html(
        self,
        url: str,
        referer: str,
    ) -> Tuple[Optional[str], Optional[Dict[str, Any]]]:
        try:
            response = await self._client.get(
                url,
                headers=_ajax_headers(referer, self.cookie_header()),
            )
            text = response.text
            await self.save_cookies()
            if response.status_code >= 400:
                return None, {
                    "url": url,
                    "reason": f"listing_ajax_status:{response.status_code}",
                    "body_preview": text[:500],
                }
            if _is_wall_html(text):
                return None, {
                    "url": url,
                    "reason": "listing_ajax_human_check_or_captcha_wall",
                    "body_preview": _clean_text(text[:500]),
                }
            if _looks_like_10times_limit_wall(text):
                return None, {
                    "url": url,
                    "reason": "daily_limit_wall",
                    "body_preview": _clean_text(text[:500]),
                }
            return text, None
        except Exception as error:
            return None, {"url": url, "reason": "listing_ajax_fetch_exception", "error": str(error)}


async def crawl_ten_times_events_with_diagnostics_new(
    *,
    list_url: str = TEN_TIMES_DEFAULT_LIST_URL,
    limit: int = 50,
    pages: int = 1,
    max_pages: int = 100,
    enrich_details: bool = True,
    cookie_path: Path | str = DEFAULT_COOKIE_PATH,
    bootstrap_cloudflare: bool = False,
    refresh_login_on_block: bool = True,
    login_headless: bool = False,
) -> Dict[str, Any]:
    all_pages = pages <= 0
    effective_pages = max_pages if all_pages else max(1, pages)
    diagnostics: Dict[str, Any] = {
        "source": "html_session",
        "list_url": list_url,
        "pages_requested": pages,
        "max_pages": max_pages,
        "all_pages": all_pages,
        "list_pages_fetched": 0,
        "detail_pages_fetched": 0,
        "login_refresh_triggered": False,
        "page_results": [],
    }
    failures: List[Dict[str, Any]] = []
    parse_failures: List[Dict[str, Any]] = []
    events_by_url: Dict[str, Dict[str, Any]] = {}

    async with TenTimesSessionClient(cookie_path=cookie_path) as session:
        if bootstrap_cloudflare:
            await session.bootstrap_cloudflare_cookies(url=list_url)

        html, failure = await session.get_html(list_url)
        if failure and refresh_login_on_block and _should_refresh_10times_login(failure):
            diagnostics["login_refresh_triggered"] = True
            try:
                await session.clear_cookies()
                login_result = await session.login_with_temporary_email_browser(
                    headless=login_headless,
                    post_login_url=list_url,
                    listen_event_api=False,
                )
                diagnostics["login_refresh"] = {
                    "email": login_result.email,
                    "otp_received": bool(login_result.otp),
                    "otp_request_ok": login_result.otp_request.ok,
                    "verify_ok": bool(login_result.verify and login_result.verify.ok),
                    "post_login_url": login_result.post_login_url,
                }
                html, retry_failure = await session.get_html(list_url)
                if retry_failure:
                    failures.append({**failure, "source": "session_html_before_login_refresh"})
                    failure = retry_failure
                else:
                    failure = None
            except Exception as error:
                diagnostics["login_refresh_error"] = str(error)

        if failure:
            failures.append({**failure, "source": "session_html"})
        if not html:
            return {"events": [], "parse_failures": failures, "diagnostics": diagnostics}

        diagnostics["list_pages_fetched"] += 1
        list_events, detail_urls = _parse_list_events(html, list_url)
        for event in list_events:
            if event.get("sourceUrl"):
                events_by_url[event["sourceUrl"]] = event
        diagnostics["page_results"].append(
            {
                "page": 1,
                "source": "session_html",
                "parsed_events": len(list_events),
                "new_events": len(events_by_url),
                "total_events": len(events_by_url),
            }
        )

        current_page_html = html
        for page in range(2, effective_pages + 1):
            if len(events_by_url) >= limit:
                diagnostics["stop_reason"] = "limit_reached"
                break

            page_url = _build_listing_page_url(list_url, page)
            ajax_url = _build_listing_ajax_url(list_url, page, current_page_html)
            if ajax_url:
                page_html, page_failure = await session.get_listing_ajax_html(ajax_url, referer=list_url)
                page_source = "session_listing_ajax"
            else:
                page_html = None
                page_failure = {
                    "url": list_url,
                    "reason": "missing_10times_listing_pagination_ids",
                    "page": page,
                }
                page_source = "session_listing_ajax"

            if page_failure or not page_html:
                failures.append({**page_failure, "source": page_source, "page": page})
                page_html, page_failure = await session.get_html(page_url, referer=list_url)
                page_source = "session_html_page"

            if page_failure:
                failures.append({**page_failure, "source": page_source, "page": page})
                continue
            if not page_html:
                continue

            diagnostics["list_pages_fetched"] += 1
            page_events, page_detail_urls = _parse_list_events(page_html, page_url)
            detail_urls.extend(page_detail_urls)
            before_count = len(events_by_url)
            for event in page_events:
                if event.get("sourceUrl"):
                    events_by_url.setdefault(event["sourceUrl"], event)
            new_count = len(events_by_url) - before_count
            diagnostics["page_results"].append(
                {
                    "page": page,
                    "source": page_source,
                    "url": page_url,
                    "parsed_events": len(page_events),
                    "new_events": new_count,
                    "total_events": len(events_by_url),
                }
            )
            if _build_listing_ajax_url(list_url, page + 1, page_html):
                current_page_html = page_html
            if all_pages and len(events_by_url) == before_count:
                diagnostics["stop_reason"] = "no_new_events_on_page"
                diagnostics["stop_page"] = page
                break

        detail_urls = list(dict.fromkeys(detail_urls))[:limit]
        if enrich_details and detail_urls:
            semaphore = asyncio.Semaphore(3)

            async def fetch_detail(url: str) -> None:
                async with semaphore:
                    detail_html, detail_failure = await session.get_html(url, referer=list_url)
                    if detail_failure:
                        failures.append({**detail_failure, "source": "session_detail"})
                        return
                    if not detail_html:
                        return
                    diagnostics["detail_pages_fetched"] += 1
                    detail_event = _parse_detail_event(detail_html, url)
                    if url in events_by_url:
                        events_by_url[url] = _merge_event(events_by_url[url], detail_event)
                    else:
                        events_by_url[url] = detail_event

            await asyncio.gather(*(fetch_detail(url) for url in detail_urls))

    events = _dedupe_events(list(events_by_url.values()))[:limit]
    if not events and not failures:
        parse_failures.append({"reason": "no_events_found", "list_url": list_url})

    mapped_events = [mapped for event in events if (mapped := _map_10times_event_to_generic(event))]
    mapped_events = await _apply_reverse_geocoding(mapped_events)

    return {
        "events": mapped_events,
        "parse_failures": [*parse_failures, *failures],
        "diagnostics": diagnostics,
    }


async def crawl_ten_times_events_with_playwright_new(
    *,
    list_url: str = TEN_TIMES_DEFAULT_LIST_URL,
    limit: int = 50,
    pages: int = 1,
    max_pages: int = 100,
    enrich_details: bool = True,
    cookie_path: Path | str = DEFAULT_COOKIE_PATH,
    headless: bool = False,
    refresh_account_on_wall: bool = True,
    cloudflare_manual_wait_seconds: float = 180.0,
    cloudflare_reload_attempts: int = 2,
    cloudflare_reload_wait_seconds: float = 25.0,
    detail_concurrency: int = 3,
) -> Dict[str, Any]:
    from playwright.async_api import async_playwright

    all_pages = pages <= 0
    effective_pages = max_pages if all_pages else max(1, pages)
    diagnostics: Dict[str, Any] = {
        "source": "playwright",
        "list_url": list_url,
        "pages_requested": pages,
        "max_pages": max_pages,
        "all_pages": all_pages,
        "list_pages_fetched": 0,
        "detail_pages_fetched": 0,
        "page_results": [],
        "account_refresh_triggered": False,
        "account_refreshes": [],
        "cloudflare_manual_waits": [],
        "cloudflare_reload_attempts": cloudflare_reload_attempts,
        "cloudflare_reload_wait_seconds": cloudflare_reload_wait_seconds,
        "detail_concurrency": detail_concurrency,
    }
    failures: List[Dict[str, Any]] = []
    parse_failures: List[Dict[str, Any]] = []
    events_by_url: Dict[str, Dict[str, Any]] = {}
    detail_urls: List[str] = []
    logger.info(
        "[10times] crawl_start list_url=%s limit=%s pages=%s max_pages=%s enrich_details=%s headless=%s detail_concurrency=%s cf_wait=%s cf_reloads=%s cf_reload_wait=%s",
        list_url,
        limit,
        pages,
        max_pages,
        enrich_details,
        headless,
        detail_concurrency,
        cloudflare_manual_wait_seconds,
        cloudflare_reload_attempts,
        cloudflare_reload_wait_seconds,
    )

    async with async_playwright() as p:
        logger.info("[10times] launching_browser headless=%s", headless)
        browser = await p.chromium.launch(
            headless=headless,
            args=["--disable-blink-features=AutomationControlled"],
        )
        context = await browser.new_context(viewport={"width": 1365, "height": 900})
        page = await context.new_page()
        account_refresh_count = 0
        max_account_refreshes = 10

        async def wait_for_manual_cloudflare(target_page: Any, *, source: str, url: str) -> bool:
            if headless or cloudflare_manual_wait_seconds <= 0:
                logger.info("[10times] cloudflare_wait_skipped source=%s headless=%s wait=%s url=%s", source, headless, cloudflare_manual_wait_seconds, url)
                return False
            logger.info(
                "[10times] cloudflare_detected source=%s url=%s wait_seconds=%s reload_attempts=%s reload_wait=%s",
                source,
                url,
                cloudflare_manual_wait_seconds,
                cloudflare_reload_attempts,
                cloudflare_reload_wait_seconds,
            )
            diagnostics["cloudflare_manual_waits"].append(
                {
                    "source": source,
                    "url": url,
                    "timeout_seconds": cloudflare_manual_wait_seconds,
                    "reload_attempts": cloudflare_reload_attempts,
                }
            )
            total_started_at = time.time()

            async def reload_cloudflare_page(reason: str) -> None:
                current_url = target_page.url
                diagnostics["cloudflare_manual_waits"][-1].setdefault("reload_urls", []).append(current_url)
                diagnostics["cloudflare_manual_waits"][-1].setdefault("reload_reasons", []).append(reason)
                logger.info("Reloading 10times Cloudflare page source=%s reason=%s url=%s", source, reason, current_url)
                try:
                    await target_page.reload(wait_until="domcontentloaded", timeout=90000)
                except Exception as reload_error:
                    diagnostics["cloudflare_manual_waits"][-1].setdefault("reload_errors", []).append(str(reload_error))
                    logger.info("Playwright reload failed, navigating again url=%s error=%s", current_url, reload_error)
                    await target_page.goto(current_url, wait_until="domcontentloaded", timeout=90000)
                await target_page.wait_for_timeout(int(cloudflare_reload_wait_seconds * 1000))

            try:
                initial_html = await _safe_playwright_content(target_page)
                if _looks_like_10times_reloadable_cloudflare(initial_html):
                    diagnostics["cloudflare_manual_waits"][-1]["initial_reload"] = True
                    await reload_cloudflare_page("initial_reloadable_cloudflare")
            except Exception as error:
                diagnostics["cloudflare_manual_waits"][-1].setdefault("reload_errors", []).append(str(error))
            for reload_index in range(max(0, cloudflare_reload_attempts) + 1):
                started_at = time.time()
                while time.time() - started_at < cloudflare_manual_wait_seconds:
                    await _auto_tick_cloudflare(target_page)
                    await target_page.wait_for_timeout(3000)
                    try:
                        html_after_wait = await _safe_playwright_content(target_page)
                    except Exception:
                        continue
                    if not _looks_like_10times_security_verification(html_after_wait):
                        logger.info("[10times] cloudflare_resolved source=%s url=%s reloads_used=%s waited_seconds=%s", source, target_page.url, reload_index, round(time.time() - total_started_at, 1))
                        diagnostics["cloudflare_manual_waits"][-1]["resolved"] = True
                        diagnostics["cloudflare_manual_waits"][-1]["reloads_used"] = reload_index
                        diagnostics["cloudflare_manual_waits"][-1]["waited_seconds"] = round(time.time() - total_started_at, 1)
                        return True
                if reload_index < max(0, cloudflare_reload_attempts):
                    try:
                        await reload_cloudflare_page(f"wait_timeout_{reload_index + 1}")
                    except Exception as error:
                        diagnostics["cloudflare_manual_waits"][-1].setdefault("reload_errors", []).append(str(error))
            diagnostics["cloudflare_manual_waits"][-1]["resolved"] = False
            diagnostics["cloudflare_manual_waits"][-1]["waited_seconds"] = round(time.time() - total_started_at, 1)
            logger.info("[10times] cloudflare_not_resolved source=%s url=%s waited_seconds=%s", source, target_page.url, diagnostics["cloudflare_manual_waits"][-1]["waited_seconds"])
            return False

        async def refresh_browser_session() -> bool:
            nonlocal browser, context, page, account_refresh_count
            if not refresh_account_on_wall or account_refresh_count >= max_account_refreshes:
                logger.info("[10times] account_refresh_skipped enabled=%s count=%s max=%s", refresh_account_on_wall, account_refresh_count, max_account_refreshes)
                return False
            diagnostics["account_refresh_triggered"] = True
            try:
                logger.info("[10times] account_refresh_start count=%s", account_refresh_count + 1)
                login_result = await _refresh_10times_account_with_browser(
                    cookie_path=cookie_path,
                    list_url=list_url,
                    headless=headless,
                )
                account_refresh_count += 1
                refresh_record = {
                    "index": account_refresh_count,
                    "email": login_result.email,
                    "otp_received": bool(login_result.otp),
                    "otp_request_ok": login_result.otp_request.ok,
                    "verify_ok": bool(login_result.verify and login_result.verify.ok),
                    "post_login_url": login_result.post_login_url,
                }
                diagnostics["account_refreshes"].append(refresh_record)
                diagnostics["account_refresh"] = refresh_record
                logger.info("[10times] account_refresh_done email=%s verify_ok=%s", login_result.email, bool(login_result.verify and login_result.verify.ok))
                await browser.close()
                browser = await p.chromium.launch(
                    headless=headless,
                    args=["--disable-blink-features=AutomationControlled"],
                )
                context = await browser.new_context(viewport={"width": 1365, "height": 900})
                page = await context.new_page()
                return True
            except Exception as error:
                diagnostics["account_refresh_error"] = str(error)
                logger.info("[10times] account_refresh_failed error=%s", error)
                return False

        async def goto_listing_page(target_page: int) -> bool:
            logger.info("[10times] goto_listing_page target_page=%s url=%s", target_page, list_url)
            await page.goto(list_url, wait_until="domcontentloaded", timeout=90000)
            if target_page <= 1:
                return True
            for candidate_page in range(2, target_page + 1):
                clicked = await _click_listing_page_number(page, candidate_page)
                if not clicked:
                    return False
            return True

        page_number = 1
        try:
            logger.info("[10times] goto_initial_list url=%s", list_url)
            await page.goto(list_url, wait_until="domcontentloaded", timeout=90000)
            logger.info("[10times] initial_list_loaded current_url=%s", page.url)
        except Exception as error:
            logger.info("[10times] initial_list_failed error=%s", error)
            failures.append(
                {
                    "url": list_url,
                    "page": page_number,
                    "source": "playwright_page",
                    "reason": "playwright_page_exception",
                    "error": str(error),
                }
            )

        while not failures or diagnostics["list_pages_fetched"] > 0:
            if page_number > effective_pages:
                diagnostics["stop_reason"] = "max_pages_reached"
                logger.info("[10times] stop reason=max_pages_reached page=%s effective_pages=%s", page_number, effective_pages)
                break
            if len(events_by_url) >= limit:
                diagnostics["stop_reason"] = "limit_reached"
                logger.info("[10times] stop reason=limit_reached count=%s limit=%s", len(events_by_url), limit)
                break

            page_url = page.url
            try:
                logger.info("[10times] read_list_page page=%s url=%s", page_number, page_url)
                await page.wait_for_timeout(2500)
                await _scroll_for_event_api(page)
                html = await _safe_playwright_content(page)
            except Exception as error:
                logger.info("[10times] read_list_page_failed page=%s url=%s error=%s", page_number, page_url, error)
                failures.append(
                    {
                        "url": page_url,
                        "page": page_number,
                        "source": "playwright_page",
                        "reason": "playwright_page_exception",
                        "error": str(error),
                    }
                )
                continue

            if _is_wall_html(html) or _looks_like_10times_limit_wall(html):
                logger.info("[10times] wall_detected page=%s url=%s security=%s limit=%s", page_number, page_url, _looks_like_10times_security_verification(html), _looks_like_10times_limit_wall(html))
                if _looks_like_10times_security_verification(html) and await wait_for_manual_cloudflare(
                    page,
                    source="playwright_page",
                    url=page_url,
                ):
                    continue
                if await refresh_browser_session():
                    try:
                        navigated = await goto_listing_page(page_number)
                        if not navigated:
                            diagnostics["stop_reason"] = "cannot_restore_listing_page_after_account_refresh"
                            break
                        continue
                    except Exception as error:
                        diagnostics["account_refresh_error"] = str(error)
                failures.append(
                    {
                        "url": page_url,
                        "page": page_number,
                        "source": "playwright_page",
                        "reason": "wall_or_daily_limit",
                        "body_preview": _clean_text(html[:500]),
                    }
                )
                if page_number == 1:
                    break
                continue

            diagnostics["list_pages_fetched"] += 1
            page_events, page_detail_urls = _parse_list_events(html, page_url)
            logger.info("[10times] parsed_list_page page=%s parsed_events=%s detail_urls=%s", page_number, len(page_events), len(page_detail_urls))
            detail_urls.extend(page_detail_urls)
            before_count = len(events_by_url)
            for event in page_events:
                if event.get("sourceUrl"):
                    events_by_url.setdefault(event["sourceUrl"], event)
            new_count = len(events_by_url) - before_count
            diagnostics["page_results"].append(
                {
                    "page": page_number,
                    "source": "playwright_page",
                    "url": page_url,
                    "parsed_events": len(page_events),
                    "new_events": new_count,
                    "total_events": len(events_by_url),
                }
            )

            next_page = page_number + 1
            if next_page > effective_pages:
                diagnostics["stop_reason"] = "max_pages_reached"
                break
            clicked_next = await _click_listing_page_number(page, next_page)
            if not clicked_next:
                diagnostics["stop_reason"] = "no_next_pagination_button"
                diagnostics["stop_page"] = page_number
                logger.info("[10times] stop reason=no_next_pagination_button page=%s", page_number)
                break
            page_number = next_page

        detail_urls = list(dict.fromkeys(detail_urls))[:limit]
        logger.info("[10times] detail_phase enrich=%s detail_urls=%s", enrich_details, len(detail_urls))
        if enrich_details and detail_urls:
            detail_semaphore = asyncio.Semaphore(max(1, detail_concurrency))
            detail_lock = asyncio.Lock()

            async def fetch_playwright_detail(url: str) -> None:
                async with detail_semaphore:
                    logger.info("[10times] detail_start url=%s", url)
                    detail_page = await context.new_page()
                    try:
                        await fetch_playwright_detail_with_page(detail_page, url)
                    except Exception as error:
                        async with detail_lock:
                            failures.append(
                                {
                                    "url": url,
                                    "source": "playwright_detail",
                                    "reason": "playwright_detail_unhandled_exception",
                                    "error": str(error),
                                }
                            )
                    finally:
                        await detail_page.close()
                        logger.info("[10times] detail_closed url=%s", url)

            async def fetch_playwright_detail_with_page(detail_page: Any, url: str) -> None:
                detail_html = ""
                for attempt in range(2):
                    try:
                        logger.info("[10times] detail_goto url=%s attempt=%s", url, attempt + 1)
                        await detail_page.goto(url, wait_until="domcontentloaded", timeout=90000)
                        await detail_page.wait_for_timeout(1200)
                        detail_html = await _safe_playwright_content(detail_page)
                    except Exception as error:
                        logger.info("[10times] detail_failed url=%s attempt=%s error=%s", url, attempt + 1, error)
                        async with detail_lock:
                            failures.append(
                                {
                                    "url": url,
                                    "source": "playwright_detail",
                                    "reason": "playwright_detail_exception",
                                    "error": str(error),
                                }
                            )
                        detail_html = ""
                        break
                    if not (_is_wall_html(detail_html) or _looks_like_10times_limit_wall(detail_html)):
                        break
                    if _looks_like_10times_security_verification(detail_html) and await wait_for_manual_cloudflare(
                        detail_page,
                        source="playwright_detail",
                        url=url,
                    ):
                        detail_html = await _safe_playwright_content(detail_page)
                        if not (_is_wall_html(detail_html) or _looks_like_10times_limit_wall(detail_html)):
                            break
                    if attempt == 0 and detail_concurrency <= 1 and await refresh_browser_session():
                        continue
                    async with detail_lock:
                        failures.append(
                            {
                                "url": url,
                                "source": "playwright_detail",
                                "reason": "wall_or_daily_limit",
                                "body_preview": _clean_text(detail_html[:500]),
                            }
                        )
                    detail_html = ""
                    break
                if not detail_html:
                    logger.info("[10times] detail_empty url=%s", url)
                    return
                detail_event = _parse_detail_event(detail_html, url)
                detail_event = _merge_event(
                    detail_event,
                    _extract_10times_detail_enrichment(detail_html),
                )
                extra_detail_event = await _fetch_10times_detail_tabs(detail_page, url)
                if extra_detail_event:
                    detail_event = _merge_event(detail_event, extra_detail_event)
                async with detail_lock:
                    diagnostics["detail_pages_fetched"] += 1
                    logger.info("[10times] detail_parsed url=%s detail_pages_fetched=%s", url, diagnostics["detail_pages_fetched"])
                    if url in events_by_url:
                        events_by_url[url] = _merge_event(events_by_url[url], detail_event)
                    else:
                        events_by_url[url] = detail_event

            await asyncio.gather(*(fetch_playwright_detail(url) for url in detail_urls))

        await browser.close()
        logger.info("[10times] browser_closed")

    events = _dedupe_events(list(events_by_url.values()))[:limit]
    if not events and not failures:
        parse_failures.append({"reason": "no_events_found", "list_url": list_url})

    mapped_events = [mapped for event in events if (mapped := _map_10times_event_to_generic(event))]
    mapped_events = await _apply_reverse_geocoding(mapped_events)

    return {
        "events": mapped_events,
        "parse_failures": [*parse_failures, *failures],
        "diagnostics": diagnostics,
    }


async def login_10times_with_temporary_email(
    *,
    cookie_path: Path | str = DEFAULT_COOKIE_PATH,
    bootstrap_cloudflare: bool = True,
    otp_timeout_seconds: float = 90.0,
    otp_poll_interval_seconds: float = 30.0,
) -> TenTimesTemporaryEmailLoginResult:
    async with TenTimesSessionClient(cookie_path=cookie_path) as ten_times:
        return await ten_times.login_with_temporary_email(
            bootstrap_cloudflare=bootstrap_cloudflare,
            otp_timeout_seconds=otp_timeout_seconds,
            otp_poll_interval_seconds=otp_poll_interval_seconds,
        )


async def ingest_ten_times_events_to_eagle_new(
    *,
    organization_id: Optional[str],
    workspace_id: Optional[str],
    events: List[GenericMappedEventDict],
    parse_failures: Optional[List[Dict[str, Any]]] = None,
    diagnostics: Optional[Dict[str, Any]] = None,
    persist: bool = False,
) -> Dict[str, Any]:
    response = await ingest_generic_events_to_eagle(
        organization_id=organization_id,
        workspace_id=workspace_id,
        events=events,
        source_provider="10times",
        parse_failures=parse_failures,
        persist=persist,
        already_mapped=True,
    )
    response["diagnostics"] = diagnostics or {}
    return response


def _form_headers(referer: str) -> Dict[str, str]:
    return {
        **_headers(referer=referer),
        "Origin": TEN_TIMES_BASE_URL,
        "Content-Type": "application/x-www-form-urlencoded",
    }


def _build_listing_page_url(list_url: str, page: int) -> str:
    parsed = urlparse(list_url)
    query = dict(parse_qsl(parsed.query, keep_blank_values=True))
    query["page"] = str(page)
    return urlunparse(
        (
            parsed.scheme or "https",
            parsed.netloc or "10times.com",
            parsed.path or "/newyork-us/conferences",
            parsed.params,
            urlencode(query),
            parsed.fragment,
        )
    )


async def _load_playwright_cookie_file(context: Any, cookie_path: Path | str) -> None:
    return


async def _save_playwright_cookie_file(context: Any, cookie_path: Path | str) -> None:
    return


async def _click_listing_page_number(page: Any, page_number: int) -> bool:
    selector = "div.pagination span.btn"
    buttons = page.locator(selector)
    count = await buttons.count()
    target_text = str(page_number)
    for index in range(count):
        button = buttons.nth(index)
        try:
            text = _clean_text(await button.inner_text())
            class_name = await button.get_attribute("class") or ""
            if text != target_text or "current" in class_name:
                continue
            await button.scroll_into_view_if_needed(timeout=5000)
            await button.click(timeout=10000)
            await page.wait_for_timeout(4500)
            return True
        except Exception:
            continue
    return False


async def _fetch_10times_detail_tabs(page: Any, source_url: str) -> Dict[str, Any]:
    merged: Dict[str, Any] = {}
    base = source_url.rstrip("/")
    for tab in ("speakers", "exhibitors"):
        tab_url = f"{base}/{tab}"
        try:
            await page.goto(tab_url, wait_until="domcontentloaded", timeout=90000)
            await page.wait_for_timeout(2500)
            html = await _safe_playwright_content(page)
        except Exception:
            continue
        if _is_wall_html(html) or _looks_like_10times_limit_wall(html):
            continue
        merged = _merge_event(merged, _extract_10times_detail_enrichment(html))
    return merged


async def _safe_playwright_content(page: Any, *, retries: int = 5, delay_ms: int = 700) -> str:
    last_error: Optional[Exception] = None
    for _ in range(retries):
        try:
            return await page.content()
        except Exception as error:
            last_error = error
            await page.wait_for_timeout(delay_ms)
    if last_error:
        raise last_error
    return ""


async def _refresh_10times_account_with_browser(
    *,
    cookie_path: Path | str,
    list_url: str,
    headless: bool,
) -> TenTimesTemporaryEmailLoginResult:
    async with TenTimesSessionClient(cookie_path=cookie_path) as session:
        await session.clear_cookies()
        return await session.login_with_temporary_email_browser(
            headless=headless,
            force_new_email=True,
            post_login_url=list_url,
            listen_event_api=False,
        )


def _should_refresh_10times_login(failure: Dict[str, Any]) -> bool:
    reason = str(failure.get("reason") or "").lower()
    preview = str(failure.get("body_preview") or "").lower()
    return (
        reason in {"human_check_or_captcha_wall"}
        or reason in {"daily_limit_wall", "not_event_listing_page"}
        or reason == "http_status:403"
        or "just a moment" in preview
        or "enable javascript and cookies" in preview
        or "security verification" in preview
        or "you're on a roll" in preview
        or "continue research on whr.ai" in preview
        or "daily limit resets" in preview
    )


def _looks_like_10times_limit_wall(html: str) -> bool:
    text = (html or "").lower()
    return (
        'id="pagetype" value="draft-login"' in text
        or "continue research on whr.ai" in text
        or "daily limit resets" in text
        or "you're on a roll" in text
    )


def _looks_like_10times_security_verification(html: str) -> bool:
    text = (html or "").lower()
    return (
        "performing security verification" in text
        or "security service to protect against malicious bots" in text
        or "verifies you are not a bot" in text
        or "challenge-platform" in text
        or "cf-mitigated" in text
        or "just a moment" in text
        or "enable javascript and cookies" in text
    )


def _looks_like_10times_reloadable_cloudflare(html: str) -> bool:
    text = (html or "").lower()
    return (
        "<title>just a moment" in text
        or "window._cf_chl_opt" in text
        or "/cdn-cgi/challenge-platform/" in text
        or "__cf_chl_tk" in text
        or "__cf_chl_rt_tk" in text
    )


def _extract_10times_detail_enrichment(html: str) -> Dict[str, Any]:
    soup = BeautifulSoup(html or "", "html.parser")
    body_text = soup.get_text("\n", strip=True)
    lines = [_clean_text(line) for line in body_text.splitlines()]
    lines = [line for line in lines if line]
    enriched: Dict[str, Any] = {}
    meta = _extract_detail_meta(soup)
    if meta:
        enriched["meta"] = meta
    data_layer = _extract_data_layer(html)
    if data_layer:
        enriched["data_layer"] = data_layer

    about = _section_text(lines, ("About",), ("Listed In", "Timings", "Entry Fees", "Estimated Turnout"))
    if about:
        enriched["about"] = about
    listed_in = _section_lines(lines, "Listed In", ("Excited about", "You are heading", "Share", "Timings"))
    categories = [line.lstrip("# ").strip() for line in listed_in if not line.lower().startswith("listed in")]
    categories = [
        line
        for line in categories
        if line and not re.search(r"^(share|excited about|you are heading|\d+\s+people\b)", line, re.I)
    ]
    if categories:
        enriched["listed_in"] = categories

    label_map = {
        "Timings": "timings",
        "Entry Fees": "entry_fees",
        "Estimated Turnout": "estimated_turnout",
        "Event Type": "event_type",
        "Editions": "editions",
        "Frequency": "frequency",
        "Official Links": "official_links",
    }
    for label, key in label_map.items():
        value = _section_text(
            lines,
            (label,),
            (
                "Entry Fees",
                "Estimated Turnout",
                "Event Type",
                "Editions",
                "Frequency",
                "Official Links",
                "Report Error",
                "Claim this event",
                "Organizer",
                "Venue",
                "Different Located Editions",
            ),
        )
        if value:
            enriched[key] = value

    organizer_lines = _section_lines(lines, "Organizer", ("Venue", "Plan your visit", "Visitor Ticket Price", "Frequently Asked Questions"))
    organizer = _parse_named_section_entity(
        organizer_lines,
        skip_markers=("Organizer", "Queries about", "Ask Organizer", "Send Stall", "Follow Company", "Renowned"),
    )
    if organizer:
        enriched["organizer"] = organizer

    venue_lines = _section_lines(lines, "Venue", ("Plan your visit", "Visitor Ticket Price", "Frequently Asked Questions"))
    venue = _parse_named_section_entity(
        venue_lines,
        skip_markers=("Venue", "Show interest", "address", "Get Directions"),
    )
    if venue:
        enriched["venue"] = venue
        if venue.get("name"):
            enriched["venue_name"] = venue["name"]
        if venue.get("location"):
            enriched["venue_address"] = venue["location"]
    coordinates = _extract_coordinates_before_venue(lines)
    if coordinates:
        enriched["latitude"] = coordinates[0]
        enriched["longitude"] = coordinates[1]

    speakers = _parse_people_section(lines, "Speakers", ("Interested", "More Speakers", "Sponsors", "You may also like"))
    if speakers:
        enriched["speakers"] = speakers

    sponsors = _parse_sponsors_section(lines, "Sponsors", ("View All Sponsors", "You may also like", "Followers"))
    if sponsors:
        enriched["sponsors"] = sponsors
    exhibitors = _parse_exhibitors(soup)
    if exhibitors:
        enriched["exhibitors"] = exhibitors
    faqs = _parse_faqs(lines)
    if faqs:
        enriched["faqs"] = faqs
    metadata = {"source": "10times", "enriched_details": enriched}
    detail_event: Dict[str, Any] = {
        "enriched_details": enriched,
        "metadata": metadata,
    }
    if categories:
        detail_event["categories"] = categories
    if enriched.get("event_type"):
        detail_event["eventType"] = str(enriched["event_type"]).split()[0]
    if organizer.get("name"):
        detail_event["organizerName"] = organizer["name"]
    if venue.get("name") or venue.get("location"):
        detail_event["occurrence"] = {
            "venueName": venue.get("name"),
            "locationText": venue.get("location") or venue.get("name"),
        }
    if coordinates:
        detail_event["latitude"] = coordinates[0]
        detail_event["longitude"] = coordinates[1]
        detail_event["occurrence"] = {
            **(detail_event.get("occurrence") or {}),
            "latitude": coordinates[0],
            "longitude": coordinates[1],
        }
    return detail_event


def _section_lines(lines: List[str], start_label: str, end_labels: Tuple[str, ...]) -> List[str]:
    start_index = _find_line_index(lines, start_label)
    if start_index is None:
        return []
    collected: List[str] = []
    for line in lines[start_index + 1 :]:
        if any(line == end or line.startswith(f"{end} ") for end in end_labels):
            break
        collected.append(line)
    return collected


def _extract_detail_meta(soup: BeautifulSoup) -> Dict[str, Any]:
    meta: Dict[str, Any] = {}
    title = soup.find("title")
    if title:
        meta["title"] = _clean_text(title.get_text(" ", strip=True))
    canonical = soup.find("link", rel=lambda value: value and "canonical" in value)
    if canonical and canonical.get("href"):
        meta["canonicalUrl"] = canonical.get("href")
    for node in soup.find_all("meta"):
        key = node.get("name") or node.get("property")
        value = node.get("content")
        if key and value and key in {
            "description",
            "og:title",
            "og:description",
            "og:url",
            "og:image",
            "twitter:title",
            "twitter:description",
            "twitter:image",
        }:
            meta[key] = value
    return meta


def _extract_data_layer(html: str) -> List[Dict[str, Any]]:
    match = re.search(r"dataLayer\s*=\s*(\[[\s\S]*?\])\s*</script>", html or "", re.I)
    if not match:
        return []
    try:
        data = json.loads(match.group(1))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _first_regex_int(text: str, pattern: str) -> Optional[int]:
    match = re.search(pattern, text or "", re.I | re.S)
    if not match:
        return None
    try:
        return int(match.group(1).replace(",", ""))
    except ValueError:
        return None


def _first_regex_text(text: str, pattern: str) -> Optional[str]:
    match = re.search(pattern, text or "", re.I | re.S)
    if not match:
        return None
    return _clean_text(match.group(1))


def _extract_coordinates_before_venue(lines: List[str]) -> Optional[Tuple[float, float]]:
    for index, line in enumerate(lines):
        if line != "Venue" or index < 2:
            continue
        try:
            latitude = float(lines[index - 2])
            longitude = float(lines[index - 1])
        except (TypeError, ValueError):
            continue
        if -90 <= latitude <= 90 and -180 <= longitude <= 180:
            return latitude, longitude
    return None


def _parse_label_counts(lines: List[str]) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for line in lines:
        match = re.match(r"(.+?)\s+\[(\d+)\]$", line)
        if match:
            counts[match.group(1).strip()] = int(match.group(2))
    return counts


def _parse_interested_profiles(lines: List[str]) -> List[Dict[str, str]]:
    section = _section_lines_from_best_match(lines, "Followers", ("Add Profile", "View More", "Speakers", "Sponsors", "You may also like"), "Recommended")
    if not section:
        section = _section_lines(lines, "Recommended", ("Add Profile", "View More", "Speakers", "Sponsors", "You may also like"))
    if "Recommended" in section:
        section = section[section.index("Recommended") + 1 :]
    profiles: List[Dict[str, str]] = []
    skip = {
        "Followers",
        "[ Users who have shown interest for this Event ]",
        "Join Community",
        "Invite",
        "All Profiles",
        "All Countries",
        "Sort By",
        "Top Profiles",
        "Recommended",
        "Connect",
    }
    useful = [line for line in section if line not in skip and not re.match(r".+\[\d+\]$", line)]
    index = 0
    while index < len(useful):
        name = useful[index]
        if not _looks_like_profile_name(name):
            index += 1
            continue
        profile: Dict[str, str] = {"name": name}
        if index + 1 < len(useful) and useful[index + 1] != "Connect":
            role_line = useful[index + 1]
            if " at " in role_line:
                role, organization = role_line.split(" at ", 1)
                profile["role"] = role.strip()
                profile["organization"] = organization.strip()
            else:
                profile["role"] = role_line
        if index + 2 < len(useful) and useful[index + 2] != "Connect":
            profile["location"] = useful[index + 2]
        profiles.append(profile)
        index += 3
    return profiles[:100]


def _looks_like_profile_name(value: str) -> bool:
    if not value or value in {"USA", "India", "UK"}:
        return False
    if re.search(r"(\[|\]|\bProfiles?\b|\bCountries\b|\bSort By\b)", value, re.I):
        return False
    return bool(re.search(r"[A-Za-z]", value)) and len(value.split()) <= 6


def _parse_faqs(lines: List[str]) -> List[Dict[str, str]]:
    section = _section_lines(lines, "Frequently Asked Questions", ("Edition", "How would you like", "Followers", "Speakers", "Sponsors", "You may also like"))
    faqs: List[Dict[str, str]] = []
    index = 0
    while index < len(section):
        question = section[index]
        if not question.endswith("?"):
            index += 1
            continue
        answer_parts: List[str] = []
        index += 1
        while index < len(section) and not section[index].endswith("?"):
            if section[index] not in {"Helpful", "Ask More Questions", "Contact Organizer"}:
                answer_parts.append(section[index])
            index += 1
        faqs.append({"question": question, "answer": _clean_text(" ".join(answer_parts)) or ""})
    return faqs


def _parse_related_events(lines: List[str]) -> List[Dict[str, str]]:
    section = _section_lines(lines, "Related Events", ("Featured Hotels", "More Hotels", "All Events", "Loading..."))
    events: List[Dict[str, str]] = []
    index = 0
    while index + 2 < len(section):
        if re.match(r"^[A-Z][a-z]{2}\s+\d{1,2}$", section[index]) and re.match(r"^\d{4}$", section[index + 1]):
            events.append(
                {
                    "date": f"{section[index]} {section[index + 1]}",
                    "name": section[index + 2],
                    "location": section[index + 3] if index + 3 < len(section) else "",
                }
            )
            index += 4
            continue
        index += 1
    return events[:50]


def _parse_featured_hotels(lines: List[str]) -> List[Dict[str, str]]:
    section = _section_lines(lines, "Featured Hotels in New York", ("More Hotels", "All Events", "Loading..."))
    hotels: List[Dict[str, str]] = []
    index = 0
    while index < len(section):
        name = section[index]
        price = section[index + 1] if index + 1 < len(section) and section[index + 1].lower().startswith("from ") else None
        if name and not name.lower().startswith("from "):
            item = {"name": name}
            if price:
                item["price"] = price
                index += 2
            else:
                index += 1
            hotels.append(item)
            continue
        index += 1
    return hotels[:30]


def _section_lines_from_best_match(
    lines: List[str],
    start_label: str,
    end_labels: Tuple[str, ...],
    required_marker: str,
) -> List[str]:
    indexes = [
        index
        for index, line in enumerate(lines)
        if line == start_label or line.startswith(f"{start_label} ")
    ]
    for index in reversed(indexes):
        window = lines[index + 1 : index + 120]
        if required_marker in window:
            collected: List[str] = []
            for line in lines[index + 1 :]:
                if any(line == end or line.startswith(f"{end} ") for end in end_labels):
                    break
                collected.append(line)
            return collected
    return _section_lines(lines, start_label, end_labels)


def _section_text(lines: List[str], start_labels: Tuple[str, ...], end_labels: Tuple[str, ...]) -> Optional[str]:
    for label in start_labels:
        section = _section_lines(lines, label, end_labels)
        if section:
            return _clean_text(" ".join(section))
    return None


def _find_line_index(lines: List[str], label: str) -> Optional[int]:
    for index, line in enumerate(lines):
        if line == label or line.startswith(f"{label} "):
            return index
    return None


def _parse_named_section_entity(lines: List[str], skip_markers: Tuple[str, ...]) -> Dict[str, str]:
    useful = [
        line
        for line in lines
        if line and not any(marker.lower() in line.lower() for marker in skip_markers)
    ]
    useful = [
        line
        for line in useful
        if not re.search(
            r"^(USA|United States|•|,|\d+|Total Events|\d+\s+Total Events|\d+\s+Followers|Followers|[-+]?\d+\.\d+|Copy Link|WhatsApp|Facebook|Twitter|LinkedIn|More Options|View All)$",
            line,
            re.I,
        )
    ]
    entity: Dict[str, str] = {}
    if useful:
        entity["name"] = useful[0]
    location_parts = [line for line in useful[1:4] if line not in {",", entity.get("name")}]
    if location_parts:
        entity["location"] = ", ".join(location_parts[:2])
    return entity


def _parse_people_section(lines: List[str], start_label: str, end_labels: Tuple[str, ...]) -> List[Dict[str, str]]:
    section = _section_lines_from_best_match(lines, start_label, end_labels, "Speaker")
    people: List[Dict[str, str]] = []
    index = 0
    while index < len(section):
        if section[index] == "Speaker" and index + 1 < len(section):
            person = {"name": section[index + 1]}
            if index + 2 < len(section) and section[index + 2] != "Follow":
                person["role"] = section[index + 2]
            people.append(person)
            index += 3
            continue
        index += 1
    return people


def _parse_sponsors_section(lines: List[str], start_label: str, end_labels: Tuple[str, ...]) -> List[Dict[str, str]]:
    section = _section_lines_from_best_match(lines, start_label, end_labels, "Follow")
    sponsors: List[Dict[str, str]] = []
    index = 0
    while index < len(section):
        name = section[index]
        if (
            name in {"Follow", "Sponsors"}
            or not name
            or name.startswith("http")
            or re.fullmatch(r"[-+]?\d+\.\d+", name)
        ):
            index += 1
            continue
        tier = section[index + 1] if index + 1 < len(section) else None
        if tier and tier != "Follow" and not re.fullmatch(r"[-+]?\d+\.\d+", tier):
            sponsors.append({"name": name, "tier": tier})
            index += 2
        else:
            sponsors.append({"name": name})
            index += 1
    return sponsors[:100]


def _parse_exhibitors(soup: BeautifulSoup) -> List[Dict[str, str]]:
    exhibitors: List[Dict[str, str]] = []
    for block in soup.select(".exhibitorsBlock"):
        name_node = block.select_one(".exhibitorName")
        name = _clean_text(name_node.get_text(" ", strip=True)) if name_node else None
        if not name or re.search(r"Talk And Connect|Ask your questions", name, re.I):
            continue
        text = _clean_text(block.get_text(" ", strip=True)) or ""
        item: Dict[str, str] = {
            "name": name,
            "relationshipType": "EXHIBITOR",
        }
        website = None
        for link in block.select("a[href]"):
            href = link.get("href") or ""
            link_text = _clean_text(link.get_text(" ", strip=True)) or ""
            if link_text.lower() == "website" or ("http" in href and "10times.com" not in href):
                website = href
                break
        if website:
            item["website"] = website
        edition = re.search(r"\bExhibited\s+In\s+(.+?)(?:\s+Follow|\s+Website|$)", text, re.I)
        if edition:
            item["edition"] = _clean_text(edition.group(1)) or edition.group(1)
        exhibitors.append(item)
    return _dedupe_named_items(exhibitors)[:500]


def _dedupe_named_items(items: List[Dict[str, str]]) -> List[Dict[str, str]]:
    deduped: List[Dict[str, str]] = []
    seen: set[str] = set()
    for item in items:
        key = (item.get("name") or "").strip().lower()
        if not key or key in seen:
            continue
        seen.add(key)
        deduped.append(item)
    return deduped


async def _auto_tick_cloudflare(page: Any) -> None:
    """Attempt to automatically tick the Cloudflare Turnstile verification checkbox."""
    try:
        import random
        import logging
        logger = logging.getLogger(__name__)

        # Wait a bit for the iframe to be injected dynamically
        try:
            await page.wait_for_selector("iframe, div[id^='cf-chl-widget']", timeout=4000)
        except Exception:
            pass

        async def human_click(box: Dict[str, float], is_text: bool = False) -> None:
            # If we found the text label, the checkbox is to the left of it
            target_x = box["x"] - 20 if is_text else box["x"] + box["width"] / 2
            target_y = box["y"] + box["height"] / 2
            
            # Natural mouse movement
            start_x = target_x + random.uniform(10, 50)
            start_y = target_y + random.uniform(10, 50)
            await page.mouse.move(start_x, start_y, steps=random.randint(10, 20))
            await page.wait_for_timeout(random.randint(100, 300))
            
            # Move to target
            await page.mouse.move(target_x, target_y, steps=random.randint(15, 30))
            await page.wait_for_timeout(random.randint(150, 400))
            
            # Click
            await page.mouse.down()
            await page.wait_for_timeout(random.randint(60, 150))
            await page.mouse.up()
            await page.wait_for_timeout(random.randint(200, 500))

        frame_locators = page.frame_locator("iframe")
        count = await frame_locators.count()
        for i in range(count):
            frame = frame_locators.nth(i)
            # Try to find specific Cloudflare IDs and classes inside the iframe
            # 1. The checkbox label itself
            for selector in [".ctp-checkbox-label", "#cb-mark", "input[type='checkbox']"]:
                element = frame.locator(selector)
                if await element.count() > 0:
                    box = await element.first.bounding_box()
                    if box:
                        logger.debug(f"Found Cloudflare Turnstile {selector} at {box}")
                        await human_click(box, is_text=False)
                        return
            
            # 2. Find by text if the checkbox classes have changed
            text_element = frame.get_by_text("Verify you are human")
            if await text_element.count() > 0:
                box = await text_element.first.bounding_box()
                if box:
                    logger.debug(f"Found 'Verify you are human' text at {box}")
                    await human_click(box, is_text=True)
                    return
            
            # 3. Print source code of the iframe if nothing is found (for debugging)
            body = frame.locator("body")
            if await body.count() > 0:
                html_content = await body.inner_html()
                logger.debug(f"Could not find Turnstile elements. Iframe HTML: {html_content[:500]}...")
                
                # Fallback: click left side of the outer iframe box
                iframes = page.locator("iframe")
                if await iframes.count() > i:
                    iframe_element = iframes.nth(i)
                    box = await iframe_element.bounding_box()
                    if box and box["width"] > 0:
                        # left side is x + 30
                        target_box = {"x": box["x"] + 30, "y": box["y"], "width": 10, "height": box["height"]}
                        await human_click(target_box, is_text=False)
                        return

    except Exception as e:
        import logging
        logging.getLogger(__name__).debug(f"Error auto-ticking Cloudflare: {e}")


async def _wait_for_cloudflare_challenge_to_clear(page: Any, timeout_seconds: float = 30.0) -> bool:
    """Poll and attempt to auto-tick Cloudflare challenge until it clears."""
    import time
    started_at = time.time()
    while time.time() - started_at < timeout_seconds:
        html = await page.content()
        if not _looks_like_10times_security_verification(html):
            return True
        await _auto_tick_cloudflare(page)
        await page.wait_for_timeout(3000)
    return False


async def _wait_for_10times_otp(
    mail: TenMinuteMailClient,
    *,
    timeout_seconds: float,
    poll_interval_seconds: float,
) -> Optional[TemporaryEmailOtp]:
    """
    Wait for a 10times OTP using TenMinuteMailClient's messageCount-first polling.
    It only fetches message bodies with messagesAfter/<cached_count> after count increases.
    """
    return await mail.get_otp(
        timeout_seconds=timeout_seconds,
        poll_interval_seconds=poll_interval_seconds,
        otp_digits=4,
        sender_contains="10times",
    )


def _attach_event_api_listener(page: Any, event_api_calls: List[Dict[str, Any]]) -> None:
    async def on_response(response: Any) -> None:
        url = response.url
        if not _is_event_api_url(url):
            return

        request = response.request
        item: Dict[str, Any] = {
            "method": request.method,
            "url": url,
            "status": response.status,
            "requestPostData": request.post_data,
            "contentType": response.headers.get("content-type"),
        }
        try:
            body = await response.text()
            item["bodyPreview"] = body[:3000]
            parsed_json = None
            try:
                parsed_json = json.loads(body)
            except Exception:
                parsed_json = None
            if parsed_json is not None:
                item["json"] = parsed_json
        except Exception as error:
            item["bodyError"] = str(error)
        event_api_calls.append(item)

    page.on("response", lambda response: asyncio.create_task(on_response(response)))


def _is_event_api_url(url: str) -> bool:
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    if not host.endswith("10times.com"):
        return False
    lowered = url.lower()
    if any(skip in lowered for skip in ("/cdn-cgi/", "google", "analytics", "/css/", "/images/")):
        return False
    return any(marker in lowered for marker in ("/ajax", "/api", "for=scroll", "conferences"))


async def _scroll_for_event_api(page: Any) -> None:
    for _ in range(4):
        await page.mouse.wheel(0, 1800)
        await page.wait_for_timeout(1500)


def _login_result(response: httpx.Response) -> TenTimesLoginResult:
    text = response.text
    return TenTimesLoginResult(
        ok=200 <= response.status_code < 400 and not _looks_blocked(text),
        status_code=response.status_code,
        url=str(response.url),
        message=_extract_login_message(text),
        cookies={cookie.name: cookie.value for cookie in response.cookies.jar},
        body_preview=_clean_text(text[:1200]) or "",
    )


def _extract_login_message(html: str) -> Optional[str]:
    text = _clean_text(re.sub(r"<[^>]+>", " ", html or ""))
    if not text:
        return None
    for marker in (
        "We have sent a 4 digit OTP",
        "Please enter the valid login code",
        "Nearby Explore Feed Login",
    ):
        index = text.find(marker)
        if index >= 0:
            return text[index : index + 240]
    return text[:240]


def _looks_blocked(text: str) -> bool:
    lowered = (text or "").lower()
    return "enable javascript and cookies" in lowered or "security verification" in lowered or _is_wall_html(text)


def _clean_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip()
    return text or None

