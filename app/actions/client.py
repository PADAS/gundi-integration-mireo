"""Client for the Mireo Fleet web API (`.../Fleet2009/webAPIServer/`).

What the API does, from the Gundi v1 connector (cdip-integrations/mireo/mireo.py) and a read-only probe of the live
API with a test key (cdip-integrations/mireo/plan.md, section 0, "Probe results"). Mireo publishes no API docs.

- Every request carries the API key as the query parameter `api_token`. Mireo accepts it nowhere else (an
  `Authorization` header or an `api_token` header is answered 401), so the key is in every request URL.
- `GET Vehicles/All` lists the account's vehicles: `id` (a string), `registration_number`, `name` and ~30 other fields.
- `GET Vehicles/Positions?utc_from&utc_to&vehicle_id` lists one vehicle's positions, oldest first: `utc` (an int, Unix
  seconds), `pt {x: longitude, y: latitude}`, `course`, `speed`, `distance`. Mireo pads the answer with the nearest
  position before and after the window, so the caller drops what falls outside it. No window limit was seen (31 days
  answered in 1.3 s).
- A missing or wrong key is HTTP 401 ("no token", "invalid token"); a `vehicle_id` Mireo doesn't know is HTTP 500 with
  the text "Invalid argument (Parameter '…')".

The key never leaves this module in an error's text or repr, no error is raised from an httpx error (which holds the
request and its URL), and request parameters are never logged, so a traceback can't show the key either.

This module is independent of Gundi: functions take plain values, return plain values, and raise the exceptions
below. Retries, pauses and time budgets are the caller's concern.
"""
import json
import math
import re
from typing import Any, Dict, List, NamedTuple, Optional
from urllib.parse import quote, quote_plus

import httpx

DEFAULT_TIMEOUT = httpx.Timeout(30.0, connect=5.0)

# How much of an unreadable position, or of an error answer, is kept.
SAMPLE_LENGTH = 200
# A `utc` above this is not Unix seconds (milliseconds, say): unreadable rather than a date thousands of years ahead.
MAX_EPOCH_SECONDS = 1e11
# The start of the text Mireo answers an unknown vehicle_id with, under HTTP 500 (probe 2026-12-16).
UNKNOWN_VEHICLE_TEXT = "invalid argument"


# Errors

class MireoError(Exception):
    """Base class for Mireo client errors."""


class MireoConnectionError(MireoError):
    """Mireo could not be reached, or the connection broke before a full answer arrived."""

    def __init__(self, *, what: str, error_type: str, unreachable: bool = False, invalid_url: bool = False):
        self.what = what
        self.error_type = error_type  # the httpx error's name only: the error itself holds the request and its URL
        self.unreachable = unreachable  # no connection at all (as opposed to one slow answer)
        self.invalid_url = invalid_url  # the API root can't be sent to at all
        super().__init__(f"Could not reach Mireo for the {what} request: {error_type}")


class MireoAuthError(MireoError):
    """Mireo refused the API key (HTTP 401)."""

    def __init__(self, *, what: str, reason: Optional[str] = None):
        self.what = what
        self.status_code = 401
        self.reason = reason
        detail = f" ({reason})" if reason else ""
        super().__init__(f"Mireo refused the API key on the {what} request{detail}. Check the API token.")


class MireoRateLimited(MireoError):
    """Mireo refused a request for making too many (HTTP 429)."""

    def __init__(self, *, what: str):
        self.what = what
        self.status_code = 429
        super().__init__(f"Mireo rate-limited the {what} request (HTTP 429)")


class MireoUnknownVehicle(MireoError):
    """Mireo answered that it doesn't know the vehicle (HTTP 500 "Invalid argument"): the same every time."""

    def __init__(self, *, what: str):
        self.what = what
        self.status_code = 500
        super().__init__(f"Mireo doesn't know the vehicle on the {what} request (HTTP 500 \"Invalid argument\")")


class MireoRequestRejected(MireoError):
    """Mireo answered with another HTTP error status."""

    def __init__(self, *, what: str, status_code: int, text: Optional[str] = None):
        self.what = what
        self.status_code = status_code
        detail = f": {text}" if text else ""
        super().__init__(f"Mireo rejected the {what} request: HTTP {status_code}{detail}")


class MireoBadResponse(MireoError):
    """Mireo answered 2xx with something that can't be read: not JSON, or not a list."""

    def __init__(self, *, what: str, reason: str, status_code: Optional[int] = None):
        self.what = what
        self.reason = reason
        self.status_code = status_code
        super().__init__(f"Mireo returned an unreadable {what} response: {reason}")


# Values

class Vehicle(NamedTuple):
    id: str
    registration_number: Optional[str]
    name: Optional[str]

    @property
    def display_name(self) -> str:
        """The subject name v1 sent, `registration_number - name`, from the parts that are filled in; else the id.

        v1 joined them as they were and crashed when either was null (plan.md section 2).
        """
        parts = [part for part in (self.registration_number, self.name) if part]
        return " - ".join(parts) or self.id


class VehicleList(list):
    """The vehicles of an answer that could be read, and how many couldn't (no id)."""

    def __init__(self, vehicles=(), *, unreadable: int = 0):
        super().__init__(vehicles)
        self.unreadable = unreadable


class Position(NamedTuple):
    utc: int  # Unix seconds, as Mireo sends it (whole: a fraction is truncated)
    latitude: float
    longitude: float
    # The position record less `utc` and `pt`, as v1 sent it (plan.md section 0): course, speed, distance today.
    additional: Dict[str, Any]


class Positions(list):
    """The positions of an answer that could be read, and a count and sample of those that couldn't."""

    def __init__(self, positions=(), *, unreadable: int = 0, sample: Optional[str] = None):
        super().__init__(positions)
        self.unreadable = unreadable  # positions without a usable time or position
        self.sample = sample  # the last unreadable one, shortened, for the activity log


# Pure helpers

def _number(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _text(value: Any) -> Optional[str]:
    return value.strip() or None if isinstance(value, str) else None


def _id(value: Any) -> Optional[str]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = str(value).strip()
    return text or None


def _sample(item: Any) -> str:
    try:
        text = json.dumps(item, default=str)
    except (TypeError, ValueError):
        text = repr(item)
    return text[:SAMPLE_LENGTH]


def parse_position(item: Any) -> Optional[Position]:
    """A Vehicles/Positions entry, or None if it has no usable time or position."""
    if not isinstance(item, dict):
        return None
    utc = _number(item.get("utc"))
    pt = item.get("pt")
    if utc is None or utc < 0 or utc > MAX_EPOCH_SECONDS or not isinstance(pt, dict):
        return None
    longitude, latitude = _number(pt.get("x")), _number(pt.get("y"))
    if latitude is None or longitude is None:
        return None
    additional = {key: value for key, value in item.items() if key not in ("utc", "pt")}
    return Position(utc=int(utc), latitude=latitude, longitude=longitude, additional=additional)


def parse_positions(items: List[Any]) -> Positions:
    positions, unreadable, sample = [], 0, None
    for item in items:
        position = parse_position(item)
        if position is None:
            unreadable, sample = unreadable + 1, _sample(item)
            continue
        positions.append(position)
    return Positions(positions, unreadable=unreadable, sample=sample)


def parse_vehicles(items: List[Any]) -> VehicleList:
    vehicles, unreadable = [], 0
    for item in items:
        vehicle_id = _id(item.get("id")) if isinstance(item, dict) else None
        if vehicle_id is None:
            unreadable += 1
            continue
        vehicles.append(Vehicle(id=vehicle_id, registration_number=_text(item.get("registration_number")),
                                name=_text(item.get("name"))))
    return VehicleList(vehicles, unreadable=unreadable)


# Requests

def _url(base_url: str, path: str) -> str:
    # v1 appended "Vehicles/All" straight onto the stored endpoint, so it was stored with a trailing slash.
    return f"{base_url.rstrip('/')}/{path}"


def _answer_text(response: httpx.Response, api_token: str) -> Optional[str]:
    """An error answer's text, the key masked and then shortened (so no part of a key crossing the cut is left):
    Mireo answers errors as plain text (or a JSON string)."""
    try:
        text = response.text
    except Exception:
        return None
    text = _masked(text, api_token).strip().strip('"').strip()
    return text[:SAMPLE_LENGTH] or None


async def _get(base_url: str, path: str, api_token: str, params: Dict[str, Any], *, what: str,
               timeout: httpx.Timeout, http: Optional[httpx.AsyncClient]) -> Any:
    """One GET with the key, its JSON body on success. Errors never carry the request, its URL or the key."""
    url, query = _url(base_url, path), {**params, "api_token": api_token}
    try:
        if http is not None:
            response = await http.get(url, params=query, timeout=timeout)
        else:
            async with httpx.AsyncClient(timeout=timeout) as own:
                response = await own.get(url, params=query)
    except (httpx.InvalidURL, httpx.UnsupportedProtocol) as e:
        error = MireoConnectionError(what=what, error_type=type(e).__name__, invalid_url=True)
    except (httpx.ConnectError, httpx.ConnectTimeout) as e:
        error = MireoConnectionError(what=what, error_type=type(e).__name__, unreachable=True)
    except (httpx.TransportError, httpx.DecodingError) as e:
        error = MireoConnectionError(what=what, error_type=type(e).__name__)
    else:
        return _body(response, what, api_token)
    # Raised outside the except blocks, so the httpx error (and its request URL, with the key) isn't chained in.
    raise error


def _body(response: httpx.Response, what: str, api_token: str) -> Any:
    status = response.status_code
    if status == 401:
        raise MireoAuthError(what=what, reason=_answer_text(response, api_token))
    if status == 429:
        raise MireoRateLimited(what=what)
    if not 200 <= status < 300:
        text = _answer_text(response, api_token)
        if status == 500 and text and text.lower().startswith(UNKNOWN_VEHICLE_TEXT):
            raise MireoUnknownVehicle(what=what)
        raise MireoRequestRejected(what=what, status_code=status, text=text)
    try:
        return response.json()
    except ValueError:
        pass
    # Raised outside the except block, so no parser error is chained in.
    raise MireoBadResponse(what=what, reason="not JSON", status_code=status)


TOKEN_PARAMETER = re.compile(r"(api_token=)[^&\s\"'<>]*", re.IGNORECASE)


def _masked(text: str, api_token: str) -> str:
    """An answer's text with the key taken out, should Mireo ever echo it (it didn't in the probe): as written,
    URL-encoded either way, and any api_token query value."""
    text = TOKEN_PARAMETER.sub(r"\1**********", text)
    if api_token:
        for form in {api_token, quote(api_token, safe=""), quote_plus(api_token)}:
            text = text.replace(form, "**********")
    return text


async def list_vehicles(base_url: str, api_token: str, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                        http: Optional[httpx.AsyncClient] = None) -> VehicleList:
    what = "vehicle list"
    body = await _get(base_url, "Vehicles/All", api_token, {}, what=what, timeout=timeout, http=http)
    if not isinstance(body, list):
        raise MireoBadResponse(what=what, reason="expected a list", status_code=200)
    return parse_vehicles(body)


async def read_positions(base_url: str, api_token: str, vehicle_id: str, utc_from: int, utc_to: int, *,
                         timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                         http: Optional[httpx.AsyncClient] = None) -> Positions:
    """The vehicle's positions Mireo answers for `utc_from` to `utc_to` (Unix seconds), including its padding."""
    what = "positions"
    params = {"utc_from": int(utc_from), "utc_to": int(utc_to), "vehicle_id": vehicle_id}
    body = await _get(base_url, "Vehicles/Positions", api_token, params, what=what, timeout=timeout, http=http)
    if not isinstance(body, list):
        raise MireoBadResponse(what=what, reason="expected a list", status_code=200)
    return parse_positions(body)
