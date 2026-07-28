import asyncio
import html
import json
import logging
import re
import secrets
import uuid
from datetime import datetime
from typing import Any, Dict, List, Literal, Optional
from urllib.parse import urljoin

import httpx
from bs4 import BeautifulSoup, Tag

from generic_mapper import ingest_generic_events_to_eagle
from schemas import GenericMappedEventDict, GenericOccurrenceDict

logger = logging.getLogger(__name__)

DEFAULT_LIST_URL = "https://liwines.com/events/"
DEFAULT_AJAX_URL = "https://liwines.com/wp-admin/admin-ajax.php"
DEFAULT_LOGIN_URL = "https://liwines.com/login/"
SOURCE_PROVIDER = "liwines"
LiwinesSource = Literal["auto", "api", "html"]
REQUEST_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "vi,fr-FR;q=0.9,fr;q=0.8,en-US;q=0.7,en;q=0.6",
}


def _read_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = " ".join(str(value).split())
    return text or None


def _read_multiline_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    lines = []
    for line in str(value).replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        cleaned = " ".join(line.split())
        if cleaned:
            lines.append(cleaned)
    return "\n".join(lines) or None


def _first_text(*values: Any) -> Optional[str]:
    for value in values:
        text = _read_text(value)
        if text:
            return text
    return None


def _parse_json_attr(value: Any) -> List[str]:
    if not isinstance(value, str) or not value.strip():
        return []
    try:
        parsed = json.loads(html.unescape(value))
    except Exception:
        return []
    if not isinstance(parsed, list):
        return []
    return [item.strip() for item in parsed if isinstance(item, str) and item.strip()]


def _parse_liwines_datetime(date_text: Optional[str], date_attr: Optional[str] = None) -> Optional[str]:
    text = _read_text(date_text)
    if not text:
        return f"{date_attr}T00:00:00" if date_attr else None

    cleaned = re.sub(r"(\d+)(st|nd|rd|th)", r"\1", text, flags=re.IGNORECASE)
    cleaned = cleaned.replace("—", " ").replace("-", " ")
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    for fmt in ("%A, %B %d, %Y %I:%M %p", "%A, %B %d, %Y", "%B %d, %Y %I:%M %p", "%B %d, %Y"):
        try:
            return datetime.strptime(cleaned, fmt).isoformat()
        except ValueError:
            continue

    if date_attr:
        time_match = re.search(r"(\d{1,2}:\d{2}\s*[AP]M)", cleaned, flags=re.IGNORECASE)
        if time_match:
            try:
                parsed_time = datetime.strptime(time_match.group(1).upper().replace(" ", ""), "%I:%M%p").time()
                return f"{date_attr}T{parsed_time.strftime('%H:%M:%S')}"
            except ValueError:
                pass
        return f"{date_attr}T00:00:00"

    return text


def _clean_url(url: Optional[str], base_url: str = DEFAULT_LIST_URL) -> Optional[str]:
    text = _read_text(url)
    if not text:
        return None
    return urljoin(base_url, text).split("#", 1)[0]


def _extract_ajax_nonce(html_text: str) -> Optional[str]:
    match = re.search(r"var\s+myajax\s*=\s*(\{.*?\});", html_text or "", flags=re.DOTALL)
    if not match:
        return None
    try:
        payload = json.loads(match.group(1))
    except Exception:
        return None
    return _read_text(payload.get("nonce")) if isinstance(payload, dict) else None


def _cookies_to_header(cookies: List[Dict[str, Any]]) -> str:
    liwines_cookies = []
    for cookie in cookies:
        domain = str(cookie.get("domain") or "")
        name = _read_text(cookie.get("name"))
        value = cookie.get("value")
        if name and "liwines.com" in domain and value is not None:
            liwines_cookies.append(f"{name}={value}")
    return "; ".join(liwines_cookies)


def _has_logged_in_cookie(cookie_header: str) -> bool:
    return "wordpress_logged_in_" in cookie_header


def _request_headers(session_cookie: Optional[str] = None, accept: Optional[str] = None) -> Dict[str, str]:
    headers = {**REQUEST_HEADERS}
    if accept:
        headers["Accept"] = accept
    if session_cookie:
        headers["Cookie"] = session_cookie
    return headers


async def register_liwines_account_with_playwright(
    *,
    list_url: str = DEFAULT_LIST_URL,
    headless: bool = True,
    timeout_ms: int = 60000,
) -> Dict[str, Any]:
    """
    Register a throwaway LI Wines account in a browser session and return the
    resulting Cookie header plus the current myajax nonce. Sensitive values are
    returned to the caller for immediate use but are not included in diagnostics.
    """
    try:
        from playwright.async_api import TimeoutError as PlaywrightTimeoutError
        from playwright.async_api import async_playwright
    except Exception as error:
        return {
            "ok": False,
            "session_cookie": None,
            "nonce": None,
            "diagnostics": {
                "registration_attempted": True,
                "registration_ok": False,
                "registration_error": f"playwright_import_failed: {error}",
            },
        }

    account_id = uuid.uuid4().hex[:12]
    email = f"liwc_{account_id}@example.com"
    password = f"Liwines-{secrets.token_urlsafe(12)}1!"
    diagnostics: Dict[str, Any] = {
        "registration_attempted": True,
        "registration_email": email,
        "registration_ok": False,
    }

    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=headless)
        context = await browser.new_context(
            user_agent=REQUEST_HEADERS["User-Agent"],
            locale="en-US",
            viewport={"width": 1366, "height": 900},
        )
        page = await context.new_page()
        try:
            await page.goto(DEFAULT_LOGIN_URL, wait_until="domcontentloaded", timeout=timeout_ms)
            await page.evaluate("document.cookie = 'mailing-list-modal-shown=1; path=/; domain=.liwines.com'")
            await page.wait_for_selector("form.register", timeout=timeout_ms)
            try:
                await page.keyboard.press("Escape")
                await page.locator("[data-lity-close]").first.click(timeout=3000)
            except Exception:
                pass
            await page.evaluate(
                """
                () => {
                  document.querySelectorAll('.lity, .lity-wrap, .lity-container').forEach((el) => el.remove());
                  document.body.classList.remove('lity-active');
                  document.documentElement.classList.remove('lity-active');
                }
                """
            )
            await page.select_option('form.register select[name="type"]', label="Standard User")
            await page.fill('form.register input[name="first_name"]', "Lucas")
            await page.fill('form.register input[name="last_name"]', f"Crawler{account_id[:4]}")
            await page.fill('form.register input[name="user_email"]', email)
            await page.fill('form.register input[name="user_pass"]', password)
            await page.fill('form.register input[name="user_confirm_password"]', password)
            if await page.locator('form.register input[name="zip"]').count():
                await page.fill('form.register input[name="zip"]', "11954")
            if await page.locator('form.register input[name="birth_date"]').count():
                birthday = page.locator('form.register input[name="birth_date"]').first
                input_type = await birthday.get_attribute("type")
                await birthday.fill("1990-01-01" if input_type == "date" else "01/01/1990")

            submit = page.locator('form.register button[type="submit"], form.register input[type="submit"]').first
            await submit.scroll_into_view_if_needed()
            await submit.click(force=True)
            try:
                await page.wait_for_load_state("networkidle", timeout=15000)
            except PlaywrightTimeoutError:
                pass
            try:
                await page.wait_for_function(
                    "() => document.cookie.includes('wordpress_logged_in_') || document.body.innerText.toLowerCase().includes('success')",
                    timeout=20000,
                )
            except PlaywrightTimeoutError:
                pass

            cookies = await context.cookies("https://liwines.com")
            session_cookie = _cookies_to_header(cookies)
            logged_in = _has_logged_in_cookie(session_cookie)
            diagnostics.update(
                {
                    "registration_ok": logged_in,
                    "registration_cookie_count": len(cookies),
                    "registration_logged_in_cookie": logged_in,
                    "registration_final_url": page.url,
                }
            )

            nonce = None
            if logged_in:
                await page.goto(list_url, wait_until="domcontentloaded", timeout=timeout_ms)
                html_text = await page.content()
                nonce = _extract_ajax_nonce(html_text)
                diagnostics["registration_nonce_found"] = bool(nonce)

            return {
                "ok": logged_in and bool(session_cookie),
                "session_cookie": session_cookie if logged_in else None,
                "nonce": nonce,
                "diagnostics": diagnostics,
            }
        except Exception as error:
            diagnostics["registration_error"] = str(error)
            return {"ok": False, "session_cookie": None, "nonce": None, "diagnostics": diagnostics}
        finally:
            await context.close()
            await browser.close()


def _image_url_from_card(card: Tag, base_url: str) -> Optional[str]:
    image = card.select_one("img")
    if not image:
        return None
    return _clean_url(image.get("src"), base_url)


def _extract_hosted_by(text: Optional[str]) -> Optional[str]:
    value = _read_text(text)
    if not value:
        return None
    return re.sub(r"^Hosted by\s*", "", value, flags=re.IGNORECASE).strip() or None


def _parse_list_card(card: Tag, base_url: str) -> Optional[GenericMappedEventDict]:
    title_link = card.select_one(".text-base.font-bold a[href]") or card.select_one('a[href*="/event/"]')
    name = _read_text(title_link.get_text(" ", strip=True) if title_link else None)
    source_url = _clean_url(title_link.get("href") if title_link else None, base_url)
    if not name or not source_url:
        return None

    info_lines = [_read_text(p.get_text(" ", strip=True)) for p in card.select(".text-sm p")]
    info_lines = [line for line in info_lines if line]
    date_line = next((line for line in info_lines if re.search(r"\b\d{4}\b", line)), None)
    host_line = next((line for line in info_lines if line.lower().startswith("hosted by")), None)
    event_types = _parse_json_attr(card.get("data-event-types"))
    regions = _parse_json_attr(card.get("data-regions"))
    date_attr = _read_text(card.get("data-event-date"))

    metadata = {
        "sourceProvider": SOURCE_PROVIDER,
        "sourceId": _read_text(card.get("data-id")),
        "dateText": date_line,
        "eventTypes": event_types,
        "regions": regions,
        "listUrl": base_url,
    }

    occurrence: GenericOccurrenceDict = {
        "locationText": ", ".join(regions) if regions else None,
        "region": ", ".join(regions) if regions else None,
        "country": "US",
    }
    occurrence = {key: value for key, value in occurrence.items() if value not in (None, "", [], {})}  # type: ignore

    return {
        "name": name,
        "sourceUrl": source_url,
        "startAt": _parse_liwines_datetime(date_line, date_attr),
        "city": "Long Island",
        "country": "US",
        "eventType": event_types[0] if event_types else "Wine Event",
        "industry": "Wine",
        "organizerName": _extract_hosted_by(host_line),
        "eventImageUrl": _image_url_from_card(card, base_url),
        "description": date_line,
        "sourceProvider": SOURCE_PROVIDER,
        "occurrence": occurrence,
        "metadataJson": metadata,
    }


def _event_source_id(event: Dict[str, Any]) -> Optional[str]:
    metadata = event.get("metadataJson") if isinstance(event.get("metadataJson"), dict) else {}
    return _first_text(metadata.get("sourceId"), event.get("sourceId"))


def _normalize_itinerary_visit(raw_visit: Dict[str, Any]) -> Dict[str, Any]:
    address_html = _first_text(raw_visit.get("address"))
    address_text = BeautifulSoup(address_html or "", "html.parser").get_text(" ", strip=True) if address_html else None
    return {
        "id": raw_visit.get("id"),
        "title": _first_text(raw_visit.get("title")),
        "permalink": _clean_url(raw_visit.get("permalink")),
        "address": _first_text(address_text),
        "lat": raw_visit.get("lat"),
        "lng": raw_visit.get("lng"),
        "image": _clean_url(raw_visit.get("image")),
        "raw": raw_visit,
    }


def _merge_itinerary_visit(event: GenericMappedEventDict, visit: Dict[str, Any]) -> GenericMappedEventDict:
    occurrence = event.get("occurrence") if isinstance(event.get("occurrence"), dict) else {}
    lat = visit.get("lat")
    lng = visit.get("lng")
    merged_occurrence: GenericOccurrenceDict = {
        **occurrence,
        "locationText": _first_text(visit.get("address"), occurrence.get("locationText")),
        "streetAddress": _first_text(visit.get("address"), occurrence.get("streetAddress")),
        "latitude": lat if lat not in (None, "") else occurrence.get("latitude"),
        "longitude": lng if lng not in (None, "") else occurrence.get("longitude"),
        "country": _first_text(occurrence.get("country"), "US"),
    }
    metadata = event.get("metadataJson") if isinstance(event.get("metadataJson"), dict) else {}
    merged: GenericMappedEventDict = {
        **event,
        "occurrence": {key: value for key, value in merged_occurrence.items() if value not in (None, "", [], {})},  # type: ignore
        "metadataJson": {
            **metadata,
            "itineraryEnriched": True,
            "itineraryVisit": visit.get("raw") or visit,
        },
    }
    return merged


def _parse_detail_fields(html_text: str, source_url: str) -> Dict[str, Any]:
    soup = BeautifulSoup(html_text or "", "html.parser")
    detail: Dict[str, Any] = {}
    title = soup.select_one("h1")
    if title:
        detail["name"] = _read_text(title.get_text(" ", strip=True))

    subheader = soup.select_one(".subheader__body")
    if subheader:
        subheader_lines = [_read_text(item) for item in subheader.stripped_strings]
        host = next((line for line in subheader_lines if line and line.lower().startswith("hosted by")), None)
        if host:
            detail["organizerName"] = _extract_hosted_by(host)
        date_line = next((line for line in subheader_lines if line and re.search(r"\b\d{4}\b", line)), None)
        if date_line:
            detail["startAt"] = _parse_liwines_datetime(date_line)

    labels: Dict[str, str] = {}
    for item in soup.select(".visit-details__item .border-t"):
        label = _read_text(item.select_one("h3").get_text(" ", strip=True) if item.select_one("h3") else None)
        value = _read_text(item.select_one("p").get_text(" ", strip=True) if item.select_one("p") else None)
        if label and value:
            labels[label.rstrip(":").lower()] = value

    if labels.get("hosted by"):
        detail["organizerName"] = labels["hosted by"]
    if labels.get("event date") or labels.get("event time"):
        date_text = " ".join(part for part in (labels.get("event date"), labels.get("event time")) if part)
        detail["startAt"] = _parse_liwines_datetime(date_text)
    if labels.get("contact email"):
        detail["organizerContact"] = labels["contact email"]

    raw_description = ""
    description_node = soup.select_one(".wysiwyg")
    if description_node:
        raw_description = description_node.get_text("\n", strip=True)
        detail["description"] = _read_multiline_text(raw_description)

    image = soup.select_one(".visit-details__item img.wp-post-image, .subheader")
    if isinstance(image, Tag) and image.name == "img":
        detail["eventImageUrl"] = _clean_url(image.get("src"), source_url)

    text = raw_description or detail.get("description") or ""
    address_match = re.search(r"Located (?:in .*? at|at) ([^\n.]+)", text, flags=re.IGNORECASE)
    occurrence: GenericOccurrenceDict = {}
    if address_match:
        occurrence["streetAddress"] = address_match.group(1).strip()
        occurrence["locationText"] = occurrence["streetAddress"]
        occurrence["country"] = "US"
    if occurrence:
        detail["occurrence"] = occurrence

    return {key: value for key, value in detail.items() if value not in (None, "", [], {})}


async def _fetch_html(client: httpx.AsyncClient, url: str, session_cookie: Optional[str] = None) -> str:
    response = await client.get(
        url,
        headers=_request_headers(session_cookie),
    )
    response.raise_for_status()
    return response.text


async def _fetch_wp_rest_events_html(
    client: httpx.AsyncClient,
    list_url: str,
    session_cookie: Optional[str] = None,
) -> tuple[Optional[str], Dict[str, Any]]:
    """
    LI Wines is a WordPress site, but its custom event post type is not
    exposed through wp/v2. Keep this probe explicit so source=api reports
    why it cannot return structured events instead of silently scraping.
    """
    diagnostics: Dict[str, Any] = {
        "api_attempted": True,
        "api_candidates": [
            "https://liwines.com/wp-json/wp/v2/types",
            "https://liwines.com/wp-json/wp/v2/event",
            "https://liwines.com/wp-json/wp/v2/pages/37",
        ],
    }
    try:
        types_response = await client.get(
            "https://liwines.com/wp-json/wp/v2/types",
            headers=_request_headers(session_cookie),
        )
        diagnostics["types_status_code"] = types_response.status_code
        if types_response.status_code == 200:
            types_payload = types_response.json()
            diagnostics["event_type_exposed"] = "event" in types_payload
            event_route = types_payload.get("event", {}).get("rest_base") if isinstance(types_payload, dict) else None
            if event_route:
                events_response = await client.get(
                    f"https://liwines.com/wp-json/wp/v2/{event_route}",
                    params={"per_page": 100},
                    headers=_request_headers(session_cookie),
                )
                diagnostics["event_route"] = event_route
                diagnostics["event_route_status_code"] = events_response.status_code
                if events_response.status_code == 200 and events_response.text.strip().startswith("["):
                    diagnostics["api_note"] = "event_rest_route_available_but_mapper_not_implemented"
                    return None, diagnostics

        page_response = await client.get(
            "https://liwines.com/wp-json/wp/v2/pages/37",
            headers=_request_headers(session_cookie),
        )
        diagnostics["events_page_status_code"] = page_response.status_code
        if page_response.status_code == 200:
            page_payload = page_response.json()
            rendered = page_payload.get("content", {}).get("rendered", "") if isinstance(page_payload, dict) else ""
            diagnostics["events_page_rendered_length"] = len(rendered)
            if "experience-card" in rendered:
                diagnostics["api_note"] = "events_page_rest_content_contains_cards"
                return rendered, diagnostics
    except Exception as error:
        diagnostics["api_error"] = str(error)

    diagnostics["api_note"] = "no_public_wordpress_event_api_found"
    return None, diagnostics


async def _post_liwines_ajax(
    client: httpx.AsyncClient,
    *,
    action: str,
    nonce: str,
    session_cookie: str,
    post_id: Optional[str] = None,
    referer: str = DEFAULT_LIST_URL,
) -> tuple[Any, Dict[str, Any]]:
    data = {"action": action, "nonce": nonce}
    if post_id:
        data["post_id"] = post_id
    response = await client.post(
        DEFAULT_AJAX_URL,
        data=data,
        headers={
            **REQUEST_HEADERS,
            "Accept": "*/*",
            "Cookie": session_cookie,
            "Content-Type": "application/x-www-form-urlencoded",
            "Origin": "https://liwines.com",
            "Referer": referer,
            "X-Requested-With": "XMLHttpRequest",
        },
    )
    response.raise_for_status()
    try:
        payload = response.json()
    except Exception:
        payload = response.text
    meta = {
        "action": action,
        "post_id": post_id,
        "status_code": response.status_code,
        "content_type": response.headers.get("content-type"),
        "response_preview": str(payload)[:300],
    }
    return payload, meta


async def _get_itinerary_visits(
    client: httpx.AsyncClient,
    *,
    nonce: str,
    session_cookie: str,
    referer: str = DEFAULT_LIST_URL,
    diagnostics: Optional[Dict[str, Any]] = None,
) -> Dict[str, Dict[str, Any]]:
    payload, meta = await _post_liwines_ajax(
        client,
        action="get_itinerary_visits",
        nonce=nonce,
        session_cookie=session_cookie,
        referer=referer,
    )
    if diagnostics is not None:
        diagnostics["get_itinerary_visits_request"] = meta
    if not isinstance(payload, dict) or not payload.get("success"):
        return {}
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    visits = data.get("visits") if isinstance(data, dict) else []
    if diagnostics is not None:
        diagnostics["get_itinerary_visits_success"] = True
        diagnostics["get_itinerary_visits_count"] = len(visits) if isinstance(visits, list) else 0
    mapped: Dict[str, Dict[str, Any]] = {}
    if not isinstance(visits, list):
        return mapped
    for raw_visit in visits:
        if not isinstance(raw_visit, dict):
            continue
        visit = _normalize_itinerary_visit(raw_visit)
        visit_id = _read_text(visit.get("id"))
        permalink = _read_text(visit.get("permalink"))
        if visit_id:
            mapped[visit_id] = visit
        if permalink:
            mapped[permalink] = visit
    return mapped


def _ajax_payload_success(payload: Any) -> bool:
    if isinstance(payload, dict):
        return bool(payload.get("success"))
    if isinstance(payload, str):
        return payload.strip().lower() in {"success", "1", "true"}
    return False


async def _enrich_events_from_itinerary(
    client: httpx.AsyncClient,
    *,
    events: List[GenericMappedEventDict],
    nonce: str,
    session_cookie: str,
    diagnostics: Dict[str, Any],
    parse_failures: List[Dict[str, Any]],
) -> List[GenericMappedEventDict]:
    before_visits = await _get_itinerary_visits(
        client,
        nonce=nonce,
        session_cookie=session_cookie,
        diagnostics=diagnostics,
    )
    diagnostics["itinerary_initial_count"] = len({id(visit) for visit in before_visits.values()})

    missing_ids: List[str] = []
    for event in events:
        source_id = _event_source_id(event)
        source_url = event.get("sourceUrl")
        if source_id and source_id not in before_visits and source_url not in before_visits:
            missing_ids.append(source_id)

    added_count = 0
    for source_id in missing_ids:
        try:
            event_referer = next(
                (_read_text(event.get("sourceUrl")) or DEFAULT_LIST_URL for event in events if _event_source_id(event) == source_id),
                DEFAULT_LIST_URL,
            )
            payload, meta = await _post_liwines_ajax(
                client,
                action="add_visit_to_itinerary",
                nonce=nonce,
                session_cookie=session_cookie,
                post_id=source_id,
                referer=event_referer,
            )
            diagnostics.setdefault("add_visit_to_itinerary_requests", []).append(meta)
            if not _ajax_payload_success(payload):
                parse_failures.append(
                    {
                        "post_id": source_id,
                        "reason": "itinerary_add_not_successful",
                        "response_preview": str(payload)[:300],
                    }
                )
                continue
            added_count += 1
        except Exception as error:
            parse_failures.append({"post_id": source_id, "reason": "itinerary_add_failed", "error": str(error)})

    after_visits = await _get_itinerary_visits(
        client,
        nonce=nonce,
        session_cookie=session_cookie,
        diagnostics=diagnostics,
    )
    diagnostics["itinerary_added_count"] = added_count
    diagnostics["itinerary_final_count"] = len({id(visit) for visit in after_visits.values()})

    enriched: List[GenericMappedEventDict] = []
    for event in events:
        visit = None
        source_id = _event_source_id(event)
        source_url = event.get("sourceUrl")
        if source_id:
            visit = after_visits.get(source_id)
        if not visit and source_url:
            visit = after_visits.get(source_url)
        enriched.append(_merge_itinerary_visit(event, visit) if visit else event)
    diagnostics["itinerary_enriched_count"] = sum(
        1
        for event in enriched
        if isinstance(event.get("metadataJson"), dict) and event["metadataJson"].get("itineraryEnriched")
    )
    return enriched


def parse_liwines_list_html(html_text: str, list_url: str = DEFAULT_LIST_URL, limit: int = 50) -> List[GenericMappedEventDict]:
    soup = BeautifulSoup(html_text or "", "html.parser")
    events: List[GenericMappedEventDict] = []
    seen_urls = set()
    for card in soup.select(".experience-card"):
        event = _parse_list_card(card, list_url)
        if not event:
            continue
        source_url = event.get("sourceUrl")
        if source_url in seen_urls:
            continue
        seen_urls.add(source_url)
        events.append(event)
        if len(events) >= limit:
            break
    return events


async def crawl_liwines_events_with_diagnostics(
    *,
    list_url: str = DEFAULT_LIST_URL,
    limit: int = 50,
    enrich_details: bool = True,
    detail_concurrency: int = 4,
    source: LiwinesSource = "auto",
    session_cookie: Optional[str] = None,
    nonce: Optional[str] = None,
    enrich_itinerary: bool = False,
    auto_register: bool = False,
    registration_headless: bool = True,
    post_ids: Optional[List[str]] = None,
) -> Dict[str, Any]:
    parse_failures: List[Dict[str, Any]] = []
    diagnostics: Dict[str, Any] = {"list_url": list_url, "source": source}
    async with httpx.AsyncClient(timeout=45, follow_redirects=True) as client:
        if enrich_itinerary and auto_register and not session_cookie:
            registration = await register_liwines_account_with_playwright(
                list_url=list_url,
                headless=registration_headless,
            )
            diagnostics.update(registration.get("diagnostics") or {})
            session_cookie = registration.get("session_cookie") or session_cookie
            nonce = registration.get("nonce") or nonce
            if not registration.get("ok"):
                parse_failures.append(
                    {
                        "reason": "liwines_auto_registration_failed",
                        "note": "Could not create a logged-in browser session for itinerary enrichment.",
                    }
                )

        html_text: Optional[str] = None
        if source in ("auto", "api"):
            html_text, api_diagnostics = await _fetch_wp_rest_events_html(client, list_url, session_cookie=session_cookie)
            diagnostics.update(api_diagnostics)
            if source == "api" and not html_text:
                return {
                    "events": [],
                    "parse_failures": [
                        {
                            "url": list_url,
                            "reason": "no_public_wordpress_event_api_found",
                            "note": "LI Wines renders events in a custom PHP template; wp/v2 does not expose the event post type.",
                        }
                    ],
                    "diagnostics": diagnostics,
                }

        if html_text is None:
            try:
                html_text = await _fetch_html(client, list_url, session_cookie=session_cookie)
                diagnostics["html_fallback_used"] = source == "auto"
            except Exception as error:
                return {
                    "events": [],
                    "parse_failures": [{"url": list_url, "reason": "list_fetch_failed", "error": str(error)}],
                    "diagnostics": diagnostics,
                }

        if not nonce:
            nonce = _extract_ajax_nonce(html_text)
        diagnostics["ajax_nonce_found"] = bool(nonce)

        events = parse_liwines_list_html(html_text, list_url, limit)
        requested_post_ids = {str(post_id).strip() for post_id in (post_ids or []) if str(post_id).strip()}
        if requested_post_ids:
            events = [event for event in events if _event_source_id(event) in requested_post_ids]
            diagnostics["requested_post_ids"] = sorted(requested_post_ids)
            diagnostics["post_id_filtered_count"] = len(events)
        semaphore = asyncio.Semaphore(max(1, detail_concurrency))

        async def enrich_detail(event: GenericMappedEventDict) -> GenericMappedEventDict:
            source_url = event.get("sourceUrl")
            if not source_url:
                return event
            async with semaphore:
                try:
                    detail_html = await _fetch_html(client, source_url, session_cookie=session_cookie)
                    detail = _parse_detail_fields(detail_html, source_url)
                    merged = {**event, **detail}
                    if isinstance(event.get("occurrence"), dict) and isinstance(detail.get("occurrence"), dict):
                        merged["occurrence"] = {**event["occurrence"], **detail["occurrence"]}  # type: ignore[index]
                    metadata = event.get("metadataJson") if isinstance(event.get("metadataJson"), dict) else {}
                    merged["metadataJson"] = {**metadata, "detailParsed": bool(detail)}
                    return {key: value for key, value in merged.items() if value not in (None, "", [], {})}  # type: ignore
                except Exception as error:
                    parse_failures.append({"url": source_url, "reason": "detail_fetch_failed", "error": str(error)})
                    return event

        enriched_events = list(events)
        if enrich_details:
            enriched_events = list(await asyncio.gather(*(enrich_detail(event) for event in events)))

        if enrich_itinerary:
            if session_cookie and nonce:
                try:
                    enriched_events = await _enrich_events_from_itinerary(
                        client,
                        events=enriched_events,
                        nonce=nonce,
                        session_cookie=session_cookie,
                        diagnostics=diagnostics,
                        parse_failures=parse_failures,
                    )
                except Exception as error:
                    parse_failures.append({"reason": "itinerary_enrichment_failed", "error": str(error)})
            else:
                parse_failures.append(
                    {
                        "reason": "itinerary_enrichment_skipped",
                        "note": "session_cookie and a valid ajax nonce are required for logged-in itinerary enrichment.",
                    }
                )

        return {
            "events": list(enriched_events)[:limit],
            "parse_failures": parse_failures,
            "diagnostics": {
                **diagnostics,
                "enrich_details": enrich_details,
                "enrich_itinerary": enrich_itinerary,
                "auto_register": auto_register,
            },
        }


async def ingest_liwines_events_to_eagle(
    *,
    organization_id: Optional[str],
    workspace_id: Optional[str],
    events: List[Dict[str, Any]],
    parse_failures: Optional[List[Dict[str, Any]]] = None,
    diagnostics: Optional[Dict[str, Any]] = None,
    persist: bool = False,
) -> Dict[str, Any]:
    result = await ingest_generic_events_to_eagle(
        organization_id=organization_id,
        workspace_id=workspace_id,
        events=events,
        source_provider=SOURCE_PROVIDER,
        parse_failures=parse_failures,
        persist=persist,
        already_mapped=True,
    )
    result["diagnostics"] = diagnostics or {}
    return result
