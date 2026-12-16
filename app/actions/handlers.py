"""Mireo actions: check the API token, and pull every vehicle's positions into Gundi.

Built to cdip-integrations/mireo/plan.md and mireo_v2_migration.feature. The run machinery (per-vehicle progress,
bounded concurrency, the run lock and deadlines, the three-warning report, refused Gundi batches) follows the iTrack
connector; the pause, the final status, future positions and the log filter follow Wells Fargo's.

How a vehicle is read (plan.md section 0, "Per-vehicle cursor"):
  - each vehicle keeps `read_to` (up to when it has been read and handled) and `last_position` (the newest of its
    positions handled), and is read in ONE request from the earlier of the two, less READ_OVERLAP_SECONDS, to now,
    never further back than MAX_LOOKBACK_DAYS. Anchoring at its newest position means a vehicle that was silent for
    longer than the overlap is read again from there, so a backlog it uploads later is caught;
  - Mireo pads each answer with the nearest position before and after the window: those are dropped;
  - each vehicle keeps the times it sent within the overlap, so the overlap sends nothing twice;
  - positions are sent oldest first in batches, the progress saved after each, so a run cut short resumes there.

The API key travels in every request URL (Mireo accepts it nowhere else): the httpx logger drops query strings, no
client error carries the URL, and retries go through stamina.retry_context, which logs no function arguments.
"""
import asyncio
import functools
import logging
import re
import time
from collections import deque
from typing import Dict, List, NamedTuple, Optional, Set, Tuple
from urllib.parse import urlparse, urlsplit, urlunsplit

import httpx
import pydantic
import stamina
from gundi_client_v2.errors import AuthenticationError, GundiAPIError
from gundi_core.events import LogLevel
from gundi_core.schemas.v2 import Integration

from app import settings
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger, ephemeral_run, log_action_activity
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
    source_status_code,
)
from app.services.gundi import GUNDI_API_RETRY, send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.url_policy import validate_outbound_url
from app.services.utils import find_config_for_action

from . import client
from .client import (
    MireoAuthError,
    MireoConnectionError,
    MireoError,
    MireoRateLimited,
    MireoRequestRejected,
    MireoUnknownVehicle,
    Position,
    Vehicle,
)
from .configurations import DEFAULT_ENDPOINT, AuthenticateConfig, PullObservationsConfig
from .core import action_title

logger = logging.getLogger(__name__)


def _without_query(value):
    """A URL without its query string and fragment; any other value as it is."""
    if isinstance(value, httpx.URL):
        return value.copy_with(query=None, fragment=None)
    if isinstance(value, str) and "://" in value and ("?" in value or "#" in value):
        parts = urlsplit(value)
        return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
    return value


URL_WITH_QUERY = re.compile(r"://\S*\?")


class DropQueryStrings(logging.Filter):
    """Logs request URLs without their query strings, and drops a record it can't make safe (as Wells Fargo).

    Every request this connector makes has the API key in its query string, and httpx logs each request's URL at
    INFO, the template's default level. A record whose message still holds a URL with a query, or that can't be
    formatted, is not logged at all.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            if isinstance(record.args, tuple):
                record.args = tuple(_without_query(arg) for arg in record.args)
            elif isinstance(record.args, dict):
                record.args = {key: _without_query(value) for key, value in record.args.items()}
            message = record.getMessage()
        except Exception:
            return False
        return not URL_WITH_QUERY.search(message)


# On the loggers httpx and httpcore log through, so it applies whatever handlers the runner configures. A logger's
# filters don't apply to its children's records, so httpcore's are named one by one.
for _name in ("httpx", "httpcore", "httpcore.connection", "httpcore.http11", "httpcore.http2", "httpcore.proxy"):
    if not any(isinstance(existing, DropQueryStrings) for existing in logging.getLogger(_name).filters):
        logging.getLogger(_name).addFilter(DropQueryStrings())

state_manager = IntegrationStateManager()

PULL_OBSERVATIONS_ACTION_ID = "pull_observations"
# State kept under the pull action, each under its own source_id:
#   "vehicle:<id>"            {"read_to": <epoch s up to which the vehicle was read and handled>,
#                             "last_position": <epoch s of its newest position handled>,
#                             "sent": [<epoch s of positions sent at or after the next read's start>]} and,
#                             while the vehicle fails, "failures": <runs in a row>, "failing_since": <epoch s>,
#                             "last_error": <text>
#   RUN_LOCK_SOURCE_ID        held while a pull runs, so a slow run is never overlapped by the next one
#   RESUME_SOURCE_ID          {"vehicle": <id>}: the first vehicle a run didn't finish
#   PAUSE_SOURCE_ID           {"until": <epoch s>, "reason": <text>}: no run calls Mireo before then
#   "__reported__:<problem>:<id>"  set for REPORT_EVERY_SECONDS once a vehicle is reported
#   UNREADABLE_REPORT_SOURCE_ID  {"at": <epoch s>, "count": n}: the last report of unreadable positions
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
RESUME_SOURCE_ID = "__pull_observations_resume__"
PAUSE_SOURCE_ID = "__pause__"
REPORTED_SOURCE_ID = "__reported__"
UNREADABLE_REPORT_SOURCE_ID = "__unreadable_data_report__"
FAILED_THIS_RUN_REPORT_SOURCE_ID = "__failed_this_run_report__"

SECONDS_PER_DAY = 24 * 3600
# A vehicle is read from the earlier of read_to and its newest position, less this, so a position uploaded up to
# this late (after newer ones were sent) is still sent.
READ_OVERLAP_SECONDS = 30 * 60
# No vehicle is read further back than this: the longest a backlog is caught up after an outage.
MAX_LOOKBACK_DAYS = 7
# A position dated further ahead than this (a tracker clock error) is skipped and counted (as Wells Fargo).
FUTURE_TOLERANCE_SECONDS = 5 * 60

# Mireo limits bursts (Level 1, 2026-12-16: HTTP 429 on the 17th request within about 2 s, no Retry-After), and the
# key is shared with the live v1 job, so a 429 blocks both. One vehicle at a time, as v1, and requests at least
# REQUEST_SPACING_SECONDS apart: the probe's 16 requests 1 s apart were all answered, and Level 1's second run made up
# to 50 requests a minute (13 in 10 s) at this spacing without a 429, so the limit is on bursts, not per minute.
VEHICLE_CONCURRENCY = 1
REQUEST_SPACING_SECONDS = 1.0
# The run's first 429 waits this long and tries once more, should the run have the time; any later 429 in the run
# pauses the connection. v1 and v2 share the key while both run, so one collision shouldn't cost 15 minutes.
RATE_LIMIT_WAIT_SECONDS = 60
OBSERVATIONS_BATCH_SIZE = 200

# Retries within a run, for failures that may pass: Mireo unreachable or slow, or a server error. Never for a refused
# key, an unknown vehicle or rate limiting, which pauses the connection instead (plan.md section 0, error table).
VEHICLE_LIST_ATTEMPTS = 3
POSITIONS_ATTEMPTS = 2
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = VEHICLE_LIST_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30

# After rate limiting, no run calls Mireo for this long (as Wells Fargo). A refused key doesn't pause: the next run
# tries again, so a fixed key works at once (the Bidtrack review).
PAUSE_SECONDS = 15 * 60
# A saved pause ending further ahead than this is damaged, and ignored, so it can't pause the connection for good.
PAUSE_CLOCK_TOLERANCE_SECONDS = 60

# The activity log (the portal's Logs tab) gets at most three warnings a run, whatever the number of vehicles or
# positions (plan.md section 0, "Logging budget"): the vehicles that failed this run, those that can't be pulled, and
# positions that couldn't be read. A vehicle failing on an error that may pass is listed in its run's warning for this
# many runs in a row; after that it is reported as one that can't be pulled, at most once every REPORT_EVERY_SECONDS.
FAILED_RUNS_BEFORE_DAILY_REPORT = 3
REPORT_EVERY_SECONDS = 24 * 3600
# Unreadable positions are reported once every REPORT_EVERY_SECONDS, or sooner when a run finds this many times as
# many as the last report did.
UNREADABLE_REPORT_JUMP = 10
REPORT_TIMEOUT_SECONDS = 20
REPORT_STATE_TIMEOUT_SECONDS = 5
CANCELLED_REPORT_TIMEOUT_SECONDS = 10

# No batch is sent to Gundi later than this before the runner's limit (MAX_ACTION_EXECUTION_TIME): room for the Gundi
# retry loop (its timeout plus its longest wait; see app/services/gundi.py), the end-of-run report and the saves. The
# runner's clock starts before the handler does (the activity logger first publishes the run's start, which may take
# up to its 20 s timeout), so that much more is kept in hand. As iTrack.
ACTION_START_ALLOWANCE_SECONDS = 20
STOP_SENDING_BEFORE_LIMIT_SECONDS = (int(GUNDI_API_RETRY["timeout"] + GUNDI_API_RETRY["wait_max"])
                                     + REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30)
# No Mireo call is started later than this before the runner's limit.
STOP_CALLING_BEFORE_LIMIT_SECONDS = STOP_SENDING_BEFORE_LIMIT_SECONDS + 30
# A send to Gundi still in flight this long before the runner's limit is cut off (its positions are sent next run).
SEND_HARD_STOP_BEFORE_LIMIT_SECONDS = REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's lock never expires
# and a run never releases a lock a later run has taken. It expires before the next scheduled run (every 600 s).
RUN_LOCK_TTL_MARGIN_SECONDS = 30
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all.
RUN_LOCK_RELEASE_SECONDS = 45

# Gundi statuses that reject the observations sent rather than the integration. A rejected request is split in
# halves and sent again, so only the observations Gundi refuses are rejected. One refused on its own is skipped and
# counted when Gundi accepted others this run; when Gundi refuses everything, nothing is skipped, no progress is
# saved, and the run ends with Gundi's error (plan.md section 0, "Positions Gundi refuses"). A batch holds one
# position per time (duplicates are dropped first), so a split never separates positions with the same time.
GUNDI_REJECTED_DATA_STATUSES = frozenset({400, 413, 422})
GUNDI_SPLIT_REQUESTS_PER_RUN = 50

# Why a position is not sent, as counted in the run's result.
OUTSIDE_WINDOW, ZERO_POSITION, OUT_OF_RANGE, ALREADY_SENT, DUPLICATE, IN_THE_FUTURE = (
    "outside_window", "zero_position", "out_of_range", "already_sent", "duplicate", "in_the_future")
# Why a vehicle can't be pulled, in the daily report.
UNKNOWN, KEEPS_FAILING = "unknown", "keeps_failing"
# Where a vehicle's failure came from, to name the cause when every vehicle a run reached failed.
FROM_MIREO, UNKNOWN_TO_MIREO, MIREO_UNREACHABLE, REJECTED_BY_GUNDI = "mireo", "unknown", "unreachable", "gundi"

# Pub/Sub redelivers a run that fails with a retryable error (retry_policies.py), and a bad response WITHOUT a status
# is retryable. An answer that will be the same next time (a refused key, an unreadable response) is given this
# status explicitly, so it isn't redelivered; the next scheduled run tries again anyway (plan.md section 0).
FINAL_STATUS = 400


def _clock() -> float:
    return time.monotonic()


async def _sleep(seconds: float):
    await asyncio.sleep(seconds)


def _now() -> float:
    return time.time()


@functools.lru_cache(maxsize=None)
def _warn_short_limit(limit: float, kept: float):
    """Logged once per process for each limit, not on every run: the limit only changes per deployment."""
    logger.warning("MAX_ACTION_EXECUTION_TIME (%s s) is short for a pull, which keeps %s s in hand for slow "
                   "calls; keeping %.0f s instead.", limit, STOP_CALLING_BEFORE_LIMIT_SECONDS, kept)


def _deadlines(started_at: float) -> Tuple[float, float, float]:
    """When a run stops starting Mireo calls, when it stops sending to Gundi, and when it cuts off a send."""
    limit = settings.MAX_ACTION_EXECUTION_TIME
    scale = min(1.0, limit / 2 / STOP_CALLING_BEFORE_LIMIT_SECONDS)
    if scale < 1:
        _warn_short_limit(limit, STOP_CALLING_BEFORE_LIMIT_SECONDS * scale)
    return (started_at + limit - STOP_CALLING_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - STOP_SENDING_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - SEND_HARD_STOP_BEFORE_LIMIT_SECONDS * scale)


# Settings

class Credentials(NamedTuple):
    base_url: str
    api_token: pydantic.SecretStr  # unwrapped only inside a request, so a repr or traceback shows it masked

    def __repr__(self) -> str:
        return f"Credentials(base_url={self.base_url!r}, api_token=SecretStr('**********'))"


def _base_url(endpoint: Optional[str]) -> str:
    """The Mireo API root, from the Connection URL in the Authentication settings, checked before any request.

    The messages never repeat the URL: it may hold the key.
    """
    base_url = (endpoint or "").strip() or DEFAULT_ENDPOINT
    check = "check the Connection URL in the connection's Authentication settings."
    if "@" in base_url:
        # A user name or password (user:pass@host). Checked on the whole text, first: urlparse misses them when the
        # password holds "#", "/" or "?", and an API root has no other use for "@" (as iTrack and Wells Fargo).
        raise IntegrationConfigurationError(
            f"The Mireo API URL must not contain a user name or password: {check}")
    parsed = urlparse(base_url)
    if parsed.query or parsed.fragment or "?" in base_url or "#" in base_url:
        # A URL pasted with ?api_token=... would keep the key in a field that isn't a secret, and request paths
        # would land after the query string.
        raise IntegrationConfigurationError(
            "The Mireo API URL must be the API root, without a ?query or #fragment (put the API token in the API "
            f"token field): {check}")
    # Every request carries the key in its URL, so plain http is refused.
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise IntegrationConfigurationError(
            f"The Mireo API URL must be a full URL starting with https:// (for example {DEFAULT_ENDPOINT}): {check}")
    try:
        port_ok = parsed.port is None or parsed.port > 0  # parsed.port raises on a port that isn't a number
        httpx.URL(base_url)
    except (ValueError, httpx.InvalidURL):
        port_ok = False
    if not port_ok or not parsed.hostname or any(char.isspace() for char in parsed.hostname):
        # Otherwise httpx refuses it at the first request, as an error no connection test would explain.
        raise IntegrationConfigurationError(f"The Mireo API URL has an invalid host or port: {check}")
    return base_url


def _get_credentials(integration: Integration, auth_config: Optional[AuthenticateConfig] = None) -> Credentials:
    """The API root and key for an integration, from its Authentication settings."""
    if auth_config is None:
        stored = find_config_for_action(configurations=integration.configurations, action_id="auth")
        if not stored:
            raise IntegrationConfigurationError(
                "The connection has no Mireo API token: set it in its Authentication settings.")
        try:
            auth_config = AuthenticateConfig.parse_obj(stored.data)
        except pydantic.ValidationError as e:
            # Name the fields only: the error text can echo the values, the key included.
            fields = sorted({".".join(str(part) for part in error["loc"]) for error in e.errors()})
            raise IntegrationConfigurationError(
                f"The connection's Authentication settings are invalid ({', '.join(fields)}): "
                "correct them in its Authentication settings.") from None
    return Credentials(base_url=_base_url(auth_config.endpoint), api_token=auth_config.api_token)


# Errors

def _as_integration_error(error: MireoError) -> IntegrationError:
    """The template's error type for a client error, so the portal shows the right category and Pub/Sub redelivers
    only what may pass (plan.md section 0, error table)."""
    if isinstance(error, MireoConnectionError):
        if error.invalid_url:
            return IntegrationConfigurationError(
                "The Mireo API URL can't be used: check the Connection URL in the connection's Authentication "
                "settings.")
        return IntegrationConnectionError(str(error))
    if isinstance(error, MireoRateLimited):
        return IntegrationRateLimitError(str(error), status_code=429)
    if isinstance(error, MireoAuthError):
        # Mireo's own 401: an auth error is final whatever its status, so it needn't be given FINAL_STATUS.
        return IntegrationAuthError(str(error), status_code=error.status_code)
    if _is_server_error(error):
        # A server error may pass, so its status is kept and Pub/Sub redelivers it.
        return IntegrationBadResponseError(str(error), status_code=error.status_code)
    # Another 4xx, an unknown vehicle, an unreadable answer: the same next time.
    return IntegrationBadResponseError(str(error), status_code=FINAL_STATUS)


def _is_server_error(error: Exception) -> bool:
    """An HTTP 5xx other than Mireo's fixed answer for an unknown vehicle."""
    return (isinstance(error, MireoRequestRejected) and isinstance(error.status_code, int)
            and error.status_code >= 500)


def _is_retryable(error: Exception) -> bool:
    if isinstance(error, MireoConnectionError):
        return not error.invalid_url  # a bad URL would fail the same way every time
    return _is_server_error(error)


def _is_systemic(error: MireoError) -> bool:
    """Whether a failure affects every vehicle, so the run stops rather than skipping one vehicle. A 401 on one
    vehicle's positions means the key was revoked mid-run (plan.md section 0, error table). A connection error on one
    vehicle fails only that vehicle: should Mireo be down, every vehicle fails and the run ends retryable."""
    if isinstance(error, (MireoRateLimited, MireoAuthError)):
        return True
    return isinstance(error, MireoConnectionError) and error.invalid_url


async def _with_retries(attempts: int, func, *args, **kwargs):
    # retry_context, not the decorator: stamina logs a decorated function's arguments, which hold the key.
    async for attempt in stamina.retry_context(on=_is_retryable, attempts=attempts,
                                               timeout=RETRY_BUDGET_SECONDS, **RETRY_WAIT):
        with attempt:
            return await func(*args, **kwargs)


# Authentication

async def _check_draft_connection_url(base_url: str):
    """Apply the runner's outbound URL policy for drafts to the Connection URL.

    On a draft (ephemeral) run the runner checks only the draft's base_url, but Mireo uses the Connection URL in the
    submitted Authentication settings, which is just as request-controlled, and sends the API key to it (in the query
    string). Saved integrations are left alone, as the runner leaves their base_url. Raises ValueError, with text that
    names only the host and resolved address, when refused.
    """
    if not (ephemeral_run.get() and settings.EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES):
        return
    await validate_outbound_url(base_url, allowlist=settings.EPHEMERAL_BASE_URL_ALLOWLIST, what="Connection URL")


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    """Check the API token by listing the account's vehicles, for the connection test.

    Ignores a pause; writes nothing. Mireo answers a wrong key with 401 (probe), so an empty list can't hide one.
    """
    try:
        credentials = _get_credentials(integration, auth_config=action_config)
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "error": e.message}
    try:
        await _check_draft_connection_url(credentials.base_url)
    except ValueError as e:
        return {"valid_credentials": False, "error": str(e)}
    try:
        vehicles = await client.list_vehicles(credentials.base_url, credentials.api_token.get_secret_value())
    except MireoAuthError as e:
        return {"valid_credentials": False, "error": str(e)}
    except MireoConnectionError as e:
        if e.invalid_url:
            return {"valid_credentials": False, "error": _as_integration_error(e).message}
        raise _as_integration_error(e) from e
    except MireoError as e:
        # Mireo could not say either way (rate limited, a server error, an unreadable answer): report the failure
        # rather than call the key invalid.
        raise _as_integration_error(e) from e
    return {"valid_credentials": True, "vehicles": len(vehicles)}


# Saved state, read defensively: older or damaged state may hold anything (plan.md section 0)

def _is_time(value) -> bool:
    """Whether a saved value is an epoch time (a number, not a bool)."""
    return (isinstance(value, (int, float)) and not isinstance(value, bool) and value == value
            and 0 <= value < client.MAX_EPOCH_SECONDS)


async def _saved_state(integration_id: str, action_id: str, source_id: str) -> dict:
    """A saved state; {} if what's saved isn't an object."""
    value = await state_manager.get_state(integration_id, action_id, source_id=source_id)
    return value if isinstance(value, dict) else {}


def _saved_time(state: dict, key: str, now_s: int) -> Optional[int]:
    """A saved time, clamped to now; None if it isn't a time."""
    value = state.get(key)
    return min(int(value), now_s) if _is_time(value) else None


def _sent_times(state: dict) -> Set[int]:
    sent = state.get("sent")
    if not isinstance(sent, list):
        return set()
    return {int(value) for value in sent if _is_time(value)}


def _paused_until(saved: dict, now: float) -> Optional[float]:
    """When the saved pause ends, if it hasn't; None if there's none, or it's damaged (too far ahead)."""
    until = saved.get("until")
    if not _is_time(until) or until <= now or until > now + PAUSE_SECONDS + PAUSE_CLOCK_TOLERANCE_SECONDS:
        return None
    return until


def _iso(epoch_s: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch_s))


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}{'s' * (count != 1)}"


# Pull observations

class _SendTimeUp(Exception):
    """Send-by came before a request to Gundi: the rest is read and sent next run."""


class _GundiRefused(Exception):
    """Gundi refused every position of a vehicle's batch: the vehicle fails for the run, and nothing of the batch is
    marked sent, so it is read and sent again next run."""

    def __init__(self, error: Exception, *, lone: bool = False):
        self.error = error
        self.status_code = source_status_code(error)
        # A batch of one refused on its own: it can't yet be told from Gundi refusing everything, so the vehicle is
        # tried again after the others (run).
        self.lone = lone
        # The status only: Gundi's answer may quote the observations, and this text reaches the Logs tab.
        super().__init__(f"Gundi refused the vehicle's positions (HTTP {self.status_code})")


class _Api:
    """Mireo calls for one run, on one HTTP client. The key is unwrapped only in the call to the client."""

    def __init__(self, credentials: Credentials, http: Optional[httpx.AsyncClient] = None, *,
                 deadline: Optional[float] = None):
        self.credentials = credentials
        self.http = http
        self.deadline = deadline  # no rate-limit wait would end after it
        self._turn = asyncio.Lock()
        self._next_at = 0.0
        self._waited_for_rate_limit = False  # once per run, not per request

    async def list_vehicles(self):
        return await self._call(VEHICLE_LIST_ATTEMPTS, client.list_vehicles, self.credentials.base_url,
                                self.credentials.api_token.get_secret_value(), http=self.http)

    async def read_positions(self, vehicle_id: str, utc_from: int, utc_to: int):
        return await self._call(POSITIONS_ATTEMPTS, client.read_positions, self.credentials.base_url,
                                self.credentials.api_token.get_secret_value(), vehicle_id, utc_from, utc_to,
                                http=self.http)

    async def _call(self, attempts: int, func, *args, **kwargs):
        try:
            return await _with_retries(attempts, self._spaced, func, *args, **kwargs)
        except MireoRateLimited:
            if (self._waited_for_rate_limit or self.deadline is None
                    or _clock() + RATE_LIMIT_WAIT_SECONDS >= self.deadline):
                raise
        self._waited_for_rate_limit = True
        logger.warning("Mireo rate-limited a request; waiting %s s and trying once more.", RATE_LIMIT_WAIT_SECONDS)
        await _sleep(RATE_LIMIT_WAIT_SECONDS)
        return await _with_retries(attempts, self._spaced, func, *args, **kwargs)

    async def _spaced(self, func, *args, **kwargs):
        """Every Mireo request, retries included, starts at least REQUEST_SPACING_SECONDS after the one before."""
        async with self._turn:
            delay = self._next_at - _clock()
            if delay > 0:
                await _sleep(delay)
            self._next_at = _clock() + REQUEST_SPACING_SECONDS
        return await func(*args, **kwargs)


def _drop_reason(position: Position, start: int, end: int, sent: Set[int], now_s: int) -> Optional[str]:
    if position.utc > now_s + FUTURE_TOLERANCE_SECONDS:
        return IN_THE_FUTURE  # a tracker clock error; counted, whether or not Mireo sent it as padding
    if not start <= position.utc <= end:
        # Mireo's padding: the nearest position before and after the window. One just after the window's end (now)
        # is read with the next window.
        return OUTSIDE_WINDOW
    if position.utc in sent:
        return ALREADY_SENT
    if position.latitude == 0 and position.longitude == 0:
        return ZERO_POSITION
    if not (-90.0 <= position.latitude <= 90.0 and -180.0 <= position.longitude <= 180.0):
        return OUT_OF_RANGE
    return None


def _observation(vehicle: Vehicle, position: Position, subject_type: str) -> dict:
    """A position as a Gundi observation, laid out as v1 sent it (plan.md section 1), with the subject type v1 got
    from its device-group settings (section 0)."""
    return {
        "source": vehicle.id,
        "source_name": vehicle.display_name,
        "subject_type": subject_type,
        "type": "tracking-device",
        "recorded_at": _iso(position.utc),
        "location": {"lat": position.latitude, "lon": position.longitude},
        "additional": dict(position.additional),
    }


def _without_observations(error: Exception) -> Exception:
    """A failed send's error without the request. The template puts a failed request's body (the observations) and
    the error text in the portal's Logs tab. Gundi's answer may quote the observations, so it is kept to its status; a
    timeout or connection error keeps its type and message, which name no data. Either way the retry verdict is
    unchanged. Any other error carries no request and is returned as is, traceback and all."""
    if isinstance(error, GundiAPIError):
        return GundiAPIError(status_code=error.status_code)
    if isinstance(error, httpx.HTTPStatusError):
        return GundiAPIError(status_code=error.response.status_code)
    if isinstance(error, httpx.RequestError):
        return type(error)(str(error))
    return error


def _vehicle_state_id(vehicle: Vehicle) -> str:
    return f"vehicle:{vehicle.id}"


def _reported_source_id(problem: str, vehicle: Vehicle) -> str:
    return f"{REPORTED_SOURCE_ID}:{problem}:{vehicle.id}"


class _Problem(NamedTuple):
    vehicle: Vehicle
    kind: str  # UNKNOWN or KEEPS_FAILING
    error: Optional[str]
    status_code: Optional[int]
    failing_since: Optional[float]


class _ObservationsPuller:
    def __init__(self, integration_id: str, api: _Api, config: PullObservationsConfig, deadline: float,
                 send_by: float, hard_stop: float):
        self.integration_id = integration_id
        self.api = api
        self.config = config
        self.deadline = deadline  # after this, no further Mireo call is made
        self.send_by = send_by  # after this, no further batch is sent to Gundi
        self.hard_stop = hard_stop  # a send still in flight at this time is cut off
        self.shared_names: set = set()
        self.sent = 0
        self.rejected = 0  # observations Gundi refused one by one, skipped as bad data
        self.rejected_by_vehicle: Dict[str, int] = {}
        self.split_requests_left = GUNDI_SPLIT_REQUESTS_PER_RUN
        self.dropped = {reason: 0 for reason in (OUTSIDE_WINDOW, ZERO_POSITION, OUT_OF_RANGE, ALREADY_SENT,
                                                 DUPLICATE, IN_THE_FUTURE)}
        self.unreadable = 0
        self.unreadable_by_vehicle: Dict[str, int] = {}
        self.unreadable_sample: Optional[str] = None
        self.failed_this_run: Dict[Tuple[str, Optional[int]], List[Vehicle]] = {}
        self.problems: List[_Problem] = []
        self.skipped: set = set()  # ids of vehicles that failed this run
        self.retry_after_others: set = set()  # ids of vehicles to pull again at the end of the queue
        self.retried: set = set()  # ids already put back once this run
        self.sent_at_refusal: Dict[str, int] = {}  # id -> self.sent when its lone position was first refused
        self.causes: Dict[str, Tuple[str, Optional[int]]] = {}
        self.timed_out: set = set()  # cut off by the run's time, pulled first next run

    def _time_is_up(self) -> bool:
        return _clock() >= self.deadline

    def label(self, vehicle: Vehicle) -> str:
        """A vehicle's name, with its id when it shares the name with another vehicle."""
        name = vehicle.display_name
        if name != vehicle.id and name in self.shared_names:
            return f"{name} (Mireo vehicle {vehicle.id})"
        return name if name != vehicle.id else f"Mireo vehicle {vehicle.id}"

    async def _warn(self, title: str, **data) -> bool:
        """Log a warning and publish it to the activity log; whether it was published."""
        logger.warning("%s (integration %s)", title, self.integration_id)
        try:
            await log_action_activity(integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID,
                                      title=title, level=LogLevel.WARNING, data=data or None)
        except Exception:
            # The warning is in the log above; failing to publish it must not fail the vehicle or the run.
            logger.exception("Could not publish a warning to the activity log (integration %s)", self.integration_id)
            return False
        return True

    async def _save_state(self, vehicle: Vehicle, state: dict):
        """Save a vehicle's state; a failure is logged, not raised: positions not marked sent are read again."""
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, state,
                                          source_id=_vehicle_state_id(vehicle))
        except Exception:
            logger.exception("Could not save vehicle %s's state (integration %s)", self.label(vehicle),
                             self.integration_id)

    # Sending

    async def _post(self, chunk: List[Tuple[Position, dict]], accepted: List[Position],
                    refused: List[Tuple[Position, Exception]]) -> None:
        """Post observations, adding each to `accepted`, or to `refused` (with Gundi's error) when Gundi refuses it
        on its own.

        A request Gundi rejects for its data is split in halves, so only the observations it refuses are skipped.
        """
        if _clock() >= self.send_by:
            raise _SendTimeUp()
        try:
            await asyncio.wait_for(
                send_observations_to_gundi(observations=[observation for _, observation in chunk],
                                           integration_id=self.integration_id),
                timeout=max(self.hard_stop - _clock(), 0))
        except asyncio.TimeoutError:
            # Cut off at the hard stop: not known to be accepted, so it is sent again next run.
            raise _SendTimeUp() from None
        except Exception as e:
            # Only Gundi refusing the request is about the data. Its login (Keycloak) answers 400 too, for a bad
            # client or grant: that ends the run. (A 400 from the portal's API key lookup can't be told apart by
            # type; it is handled as a refusal, and nothing is skipped when Gundi accepts nothing.)
            if isinstance(e, AuthenticationError):
                raise
            if source_status_code(e) not in GUNDI_REJECTED_DATA_STATUSES:
                stripped = _without_observations(e)
                if stripped is e:
                    raise
                raise stripped from None
            if len(chunk) == 1:
                refused.append((chunk[0][0], e))
                return
            if self.split_requests_left < 2:
                # The refused positions can't be told from the good ones this run: the vehicle fails alone, and the
                # batch (less what Gundi accepted) is sent again next run.
                raise _GundiRefused(e) from None
        else:
            self.sent += len(chunk)
            accepted.extend(position for position, _ in chunk)
            return
        # Split outside the except block, so an error in a half never carries Gundi's refusal (and its text, which
        # may quote the observations) as its context.
        self.split_requests_left -= 2
        half = len(chunk) // 2
        await self._post(chunk[:half], accepted, refused)
        await self._post(chunk[half:], accepted, refused)

    async def _send(self, vehicle: Vehicle, positions: List[Position], state: dict, sent: Set[int]) -> bool:
        """Send the positions oldest first in batches, saving the progress once Gundi has answered each batch; False
        if send-by came first.

        After a batch, everything up to its newest position is handled, so read_to and last_position move there: a
        run cut short is read again from there. A position Gundi refuses on its own is skipped (marked sent) only
        when Gundi accepted others of the same batch or, alone in its batch, when Gundi refuses it again after the
        vehicle was put back and accepted other positions in between. When Gundi refuses every position of a batch,
        nothing is skipped and nothing moves (_GundiRefused).
        """
        for start in range(0, len(positions), OBSERVATIONS_BATCH_SIZE):
            batch = [(position, _observation(vehicle, position, self.config.subject_type))
                     for position in positions[start:start + OBSERVATIONS_BATCH_SIZE]]
            accepted: List[Position] = []
            refused: List[Tuple[Position, Exception]] = []
            try:
                await self._post(batch, accepted, refused)
                if refused and not self._refusal_is_the_datas(vehicle, accepted, batch):
                    raise _GundiRefused(refused[-1][1], lone=len(batch) == 1)
            except _SendTimeUp:
                return False
            finally:
                answered = list(accepted)
                if refused and self._refusal_is_the_datas(vehicle, accepted, batch):
                    self.rejected += len(refused)
                    label = self.label(vehicle)
                    self.rejected_by_vehicle[label] = self.rejected_by_vehicle.get(label, 0) + len(refused)
                    logger.warning("Gundi refused %s positions of vehicle %s; skipped (HTTP %s; integration %s)",
                                   len(refused), label, source_status_code(refused[-1][1]), self.integration_id)
                    answered += [position for position, _ in refused]
                if answered:
                    sent.update(position.utc for position in answered)
                    if len(answered) == len(batch):
                        # The whole batch is handled, so everything up to its newest position is.
                        through = max(position.utc for position, _ in batch)
                        state["read_to"] = state["last_position"] = through
                        _prune(sent, through)
                    state["sent"] = sorted(sent)
                    await self._save_state(vehicle, state)
        return True

    def _refusal_is_the_datas(self, vehicle: Vehicle, accepted: List[Position], batch: list) -> bool:
        """Whether Gundi's refusal of a batch's positions is about their data, so they are skipped: it accepted others
        of the same batch, or, for a batch of one, it refused the position again after the vehicle was put back, and
        accepted other positions in between. Positions it accepted earlier in the run aren't enough: Gundi may have
        started refusing everything since."""
        if accepted:
            return True
        return (len(batch) == 1 and vehicle.id in self.retried
                and self.sent > self.sent_at_refusal.get(vehicle.id, self.sent))

    # Reading

    def _new_positions(self, positions: List[Position], start: int, end: int, sent: Set[int],
                       now_s: int) -> List[Position]:
        """The positions to send, oldest first: inside the window, not sent before, one per time, not in the future,
        with a usable location."""
        new, seen = [], set()
        for position in positions:
            reason = _drop_reason(position, start, end, sent, now_s)
            if reason is None and position.utc in seen:
                reason = DUPLICATE  # the same time twice: only the first is sent (the sent list is by time)
            if reason:
                self.dropped[reason] += 1
                continue
            seen.add(position.utc)
            new.append(position)
        new.sort(key=lambda position: position.utc)
        return new

    async def pull_vehicle(self, vehicle: Vehicle):
        if self._time_is_up():
            self.timed_out.add(vehicle.id)
            return
        state = await _saved_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, _vehicle_state_id(vehicle))
        now_s = int(_now())
        read_to = _saved_time(state, "read_to", now_s)
        last_position = _saved_time(state, "last_position", now_s)
        for key, value in (("read_to", read_to), ("last_position", last_position)):
            if value is None and key in state:
                # Read again from the lookback: positions sent twice are dropped downstream. Cleared from the state,
                # so this is logged once rather than every run.
                saved = state.pop(key)
                if saved is not None:
                    logger.warning("Ignored vehicle %s's saved %s %r: it isn't a time (integration %s)",
                                   self.label(vehicle), key, saved, self.integration_id)
        sent = _sent_times(state)
        oldest = now_s - MAX_LOOKBACK_DAYS * SECONDS_PER_DAY
        if read_to is None:
            start = max(now_s - self.config.initial_lookback_days * SECONDS_PER_DAY, oldest)
        else:
            anchor = read_to if last_position is None else min(read_to, last_position)
            start = max(anchor - READ_OVERLAP_SECONDS, oldest)
        end = now_s
        try:
            positions = await self.api.read_positions(vehicle.id, start, end)
            if positions.unreadable:
                self.unreadable += positions.unreadable
                label = self.label(vehicle)
                self.unreadable_by_vehicle[label] = self.unreadable_by_vehicle.get(label, 0) + positions.unreadable
                self.unreadable_sample = positions.sample
                logger.warning("Could not read %s positions of vehicle %s (integration %s)", positions.unreadable,
                               label, self.integration_id)
            new = self._new_positions(positions, start, end, sent, now_s)
            if not await self._send(vehicle, new, state, sent):
                self.timed_out.add(vehicle.id)  # the next run carries on from the saved state
                return
        except _GundiRefused as e:
            if e.lone and vehicle.id not in self.retried:
                # Tried again once the others are sent: should Gundi accept theirs in between, this refusal is about
                # the position's data and it's skipped, rather than holding the vehicle back run after run.
                self.sent_at_refusal[vehicle.id] = self.sent
                self.retry_after_others.add(vehicle.id)
                return
            await self._failed(vehicle, state, str(e), e.status_code, REJECTED_BY_GUNDI)
            return
        except MireoError as e:
            if _is_systemic(e):
                raise
            if isinstance(e, MireoUnknownVehicle):
                cause = UNKNOWN_TO_MIREO
            elif isinstance(e, MireoConnectionError):
                cause = MIREO_UNREACHABLE  # timed out, say: one slow vehicle doesn't end the run
            else:
                cause = FROM_MIREO
            await self._failed(vehicle, state, str(e), getattr(e, "status_code", None), cause,
                               unknown=isinstance(e, MireoUnknownVehicle))
            return
        # The whole window is read and handled.
        newest = max((p.utc for p in positions if start <= p.utc <= min(end, now_s)), default=None)
        state["read_to"] = end
        if newest is not None:
            state["last_position"] = max(newest, last_position or newest)
        elif last_position is not None:
            state["last_position"] = last_position
        _prune(sent, min(end, state.get("last_position", end)))
        state["sent"] = sorted(sent)
        for key in ("failures", "failing_since", "last_error"):
            state.pop(key, None)
        await self._save_state(vehicle, state)

    async def _failed(self, vehicle: Vehicle, state: dict, error: str, status_code: Optional[int], cause: str, *,
                      unknown: bool = False):
        """Record a vehicle's failure; it's reported at the end of the run (see _report)."""
        logger.warning("Skipped vehicle %s this run: %s (integration %s)", self.label(vehicle), error,
                       self.integration_id)
        self.skipped.add(vehicle.id)
        self.causes[vehicle.id] = (cause, status_code)
        failures = state.get("failures")
        state["failures"] = (failures if isinstance(failures, int) and not isinstance(failures, bool) else 0) + 1
        since = state.get("failing_since")
        state["failing_since"] = since if _is_time(since) else _now()
        state["last_error"] = error
        await self._save_state(vehicle, state)
        if unknown:
            # Reported at once, as it won't pass on its own: Mireo lists the vehicle but doesn't know it.
            self.problems.append(_Problem(vehicle, UNKNOWN, error, status_code, state["failing_since"]))
        elif state["failures"] > FAILED_RUNS_BEFORE_DAILY_REPORT:
            self.problems.append(_Problem(vehicle, KEEPS_FAILING, error, status_code, state["failing_since"]))
        else:
            self.failed_this_run.setdefault((error, status_code), []).append(vehicle)

    # Reporting: at most three warnings a run

    async def _report(self):
        """The run's warnings: the vehicles that failed this run, those that can't be pulled, unreadable positions.

        The first needs no Redis, so it goes first. The others are throttled through Redis; when Redis fails or is
        slow they are reported rather than hidden.
        """
        if self.failed_this_run:
            await self._report_failed_this_run()
        if self.problems:
            await self._report_problems()
        if self.unreadable or self.rejected:
            await self._report_unreadable()

    async def _report_failed_this_run(self):
        vehicles = sum(len(group) for group in self.failed_this_run.values())
        groups = sorted(self.failed_this_run.items(), key=lambda item: (item[0][0], item[0][1] or 0))
        title = f"Could not read {_plural(vehicles, 'vehicle')} this run; they are read again next run"
        if len(groups) == 1:
            title += f": {groups[0][0][0]}"
        # Once a day per connection; a vehicle failing run after run is reported on its own as one that can't be
        # pulled. Marked reported only once published, so a warning that wasn't isn't held back for a day. Should
        # Redis fail or be slow, it's reported.
        try:
            due = not await asyncio.wait_for(state_manager.get_state(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=FAILED_THIS_RUN_REPORT_SOURCE_ID),
                REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            logger.exception("Could not check when failed vehicles were last reported (integration %s); reporting "
                             "them.", self.integration_id)
            due = True
        if not due:
            logger.warning("%s (integration %s; reported in the last day)", title, self.integration_id)
            return
        if not await self._warn(title, vehicles=vehicles, errors=[
                {"error": error, "status_code": status_code, "vehicles": sorted(map(self.label, group))}
                for (error, status_code), group in groups]):
            return
        try:
            await asyncio.wait_for(state_manager.set_if_absent(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, ttl_seconds=REPORT_EVERY_SECONDS,
                source_id=FAILED_THIS_RUN_REPORT_SOURCE_ID), REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            # At worst the warning is published once more next run.
            logger.exception("Could not mark failed vehicles as reported (integration %s)", self.integration_id)

    async def _report_problems(self):
        due = await self._not_reported(self.problems)
        if not due:
            return
        reasons = {
            UNKNOWN: "Mireo lists this vehicle but answers that it doesn't know it",
            KEEPS_FAILING: f"failed {FAILED_RUNS_BEFORE_DAILY_REPORT} runs or more in a row",
        }
        title = f"{_plural(len(due), 'vehicle')} can't be pulled"
        if len(due) < len(self.problems):
            title += (f"; {len(self.problems) - len(due)} more were reported in the last "
                      f"{REPORT_EVERY_SECONDS // 3600} h")
        details = []
        for problem in sorted(due, key=lambda p: (p.kind, self.label(p.vehicle))):
            detail = {"vehicle": self.label(problem.vehicle), "reason": reasons[problem.kind]}
            if problem.error:
                detail.update(error=problem.error, status_code=problem.status_code)
            if problem.failing_since is not None:
                detail["failing_since"] = _iso(problem.failing_since)
            details.append(detail)
        if await self._warn(title, vehicles=details,
                            reported=f"once every {REPORT_EVERY_SECONDS // 3600} h per vehicle, and on the run that "
                                     "first finds it",
                            action="Check these vehicles in Mireo Fleet, or remove them from the account if they are "
                                   "no longer tracked."):
            await self._mark_reported(due)

    async def _not_reported(self, problems: List[_Problem]) -> List[_Problem]:
        """The problems not reported within REPORT_EVERY_SECONDS. Should Redis fail or be slow, all of them."""
        async def reported(problem: _Problem) -> bool:
            try:
                return bool(await state_manager.get_state(
                    self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                    source_id=_reported_source_id(problem.kind, problem.vehicle)))
            except Exception:
                logger.exception("Could not check when vehicle %s was last reported (integration %s); "
                                 "reporting it.", self.label(problem.vehicle), self.integration_id)
                return False

        try:
            flags = await asyncio.wait_for(asyncio.gather(*map(reported, problems)), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out checking which vehicles were reported (integration %s); reporting all.",
                           self.integration_id)
            return list(problems)
        return [problem for problem, flag in zip(problems, flags, strict=True) if not flag]

    async def _mark_reported(self, problems: List[_Problem]):
        """Mark problems reported for REPORT_EVERY_SECONDS; any not marked are reported again next run."""
        try:
            results = await asyncio.wait_for(asyncio.gather(
                *(state_manager.set_if_absent(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                              ttl_seconds=REPORT_EVERY_SECONDS,
                                              source_id=_reported_source_id(problem.kind, problem.vehicle))
                  for problem in problems), return_exceptions=True), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out marking vehicles reported (integration %s); they are reported again next run.",
                           self.integration_id)
            return
        for problem, result in zip(problems, results, strict=True):
            if isinstance(result, Exception):
                logger.error("Could not mark vehicle %s reported (integration %s); it is reported again next run.",
                             self.label(problem.vehicle), self.integration_id, exc_info=result)

    async def _report_unreadable(self):
        try:
            last = await asyncio.wait_for(state_manager.get_state(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=UNREADABLE_REPORT_SOURCE_ID),
                REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            logger.exception("Could not check when unreadable positions were last reported (integration %s); "
                             "reporting them.", self.integration_id)
            last = {}
        if not isinstance(last, dict):
            last = {}
        at, count = last.get("at"), last.get("count")
        recent = _is_time(at) and 0 <= _now() - at < REPORT_EVERY_SECONDS
        skipped = self.unreadable + self.rejected
        jumped = isinstance(count, int) and skipped >= UNREADABLE_REPORT_JUMP * max(count, 1)
        if recent and not jumped:
            return
        rest = "the rest of each vehicle's positions were sent"
        if not self.rejected:
            title = f"Mireo sent {_plural(self.unreadable, 'position')} v2 couldn't read; they were skipped, and {rest}"
        elif not self.unreadable:
            title = f"Gundi refused {_plural(self.rejected, 'position')}; they were skipped, and {rest}"
        else:
            title = (f"Skipped {_plural(skipped, 'position')}: {self.unreadable} Mireo sent that v2 couldn't read, "
                     f"{self.rejected} Gundi refused; {rest}")
        data = {}
        if self.unreadable:
            data.update(positions=self.unreadable, by_vehicle=dict(sorted(self.unreadable_by_vehicle.items())),
                        sample=self.unreadable_sample)
        if self.rejected:
            data.update(refused_by_gundi=self.rejected,
                        refused_by_vehicle=dict(sorted(self.rejected_by_vehicle.items())))
        if await self._warn(title, **data,
                            reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h, sooner if the count "
                                     f"grows {UNREADABLE_REPORT_JUMP}-fold"):
            try:
                await asyncio.wait_for(state_manager.set_state(
                    self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"at": _now(), "count": skipped},
                    source_id=UNREADABLE_REPORT_SOURCE_ID), REPORT_STATE_TIMEOUT_SECONDS)
            except Exception:
                logger.exception("Could not record the unreadable-positions report (integration %s)",
                                 self.integration_id)

    # The run

    async def _save_resume_point(self, vehicles: List[Vehicle], finished: set):
        """Record the first vehicle not finished, so the next run starts with it; kept even when the run fails."""
        resume = next((vehicle.id for vehicle in vehicles if vehicle.id not in finished), None)
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"vehicle": resume},
                                          source_id=RESUME_SOURCE_ID)
        except Exception:
            logger.exception("Could not save where integration %s's pull stopped; the next run starts from the top.",
                             self.integration_id)

    async def run(self, vehicles: List[Vehicle]) -> dict:
        queue = deque(vehicles)
        started: set = set()
        finished: set = set()

        async def worker():
            while queue and not self._time_is_up():
                vehicle = queue.popleft()
                started.add(vehicle.id)
                await self.pull_vehicle(vehicle)
                if vehicle.id in self.retry_after_others:
                    self.retry_after_others.discard(vehicle.id)
                    self.retried.add(vehicle.id)
                    queue.append(vehicle)
                    continue
                if vehicle.id not in self.timed_out:
                    finished.add(vehicle.id)

        try:
            tasks = [asyncio.ensure_future(worker()) for _ in range(min(VEHICLE_CONCURRENCY, len(vehicles)) or 1)]
            try:
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            except asyncio.CancelledError:
                # The runner's limit: nothing more is waited for.
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                try:
                    await asyncio.wait_for(self._report(), CANCELLED_REPORT_TIMEOUT_SECONDS)
                except Exception:
                    logger.exception("Could not report the skipped vehicles of a cancelled run (integration %s)",
                                     self.integration_id)
                raise
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            # Every failed worker's error is read, so asyncio doesn't report the others as never retrieved.
            errors = [task.exception() for task in done if not task.cancelled() and task.exception()]
            # Systemic Mireo errors first, should another error end a worker at the same time: a rate limit saves the
            # pause, a refused key names the cause.
            errors.sort(key=lambda error: not (isinstance(error, MireoError) and _is_systemic(error)))
            # Reported even when the run then fails, as those vehicles were skipped all the same.
            try:
                await asyncio.wait_for(self._report(), REPORT_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                logger.warning("Ran out of time reporting the skipped vehicles (integration %s); vehicles not yet "
                               "reported are reported on a later run.", self.integration_id)
            except Exception:
                # The report is about the run; it must not fail it, or hide the error that ended it.
                logger.exception("Could not report the skipped vehicles (integration %s)", self.integration_id)
            if errors:
                raise errors[0]
        finally:
            await self._save_resume_point(vehicles, finished)

        reached = started - self.timed_out
        if reached and reached <= self.skipped:
            self._fail_every_vehicle(reached, len(vehicles))
        return {
            "vehicles": len(vehicles),
            "observations_sent": self.sent,
            "observations_rejected": self.rejected,
            "dropped": dict(self.dropped),
            "unreadable_positions": self.unreadable,
            "vehicles_skipped": len(self.skipped),
            "vehicles_left_for_next_run": len(vehicles) - len(finished),
        }

    def _fail_every_vehicle(self, reached: set, vehicles: int):
        """Fail a run in which every vehicle it reached failed, naming where the failures came from: such a run sends
        nothing, so it fails visibly."""
        causes = {self.causes.get(vehicle_id, (FROM_MIREO, None)) for vehicle_id in reached}
        kinds = {cause for cause, _ in causes}
        counted = f"{len(reached)} of {vehicles}"
        if kinds == {UNKNOWN_TO_MIREO}:
            raise IntegrationBadResponseError(
                f"Mireo answered that it doesn't know any vehicle this run reached ({counted}); see the warnings "
                "above.", status_code=FINAL_STATUS)
        if kinds == {REJECTED_BY_GUNDI}:
            raise IntegrationError(f"Gundi refused the positions of every vehicle this run reached ({counted}); they "
                                   "are sent again next run. See the warnings above.")
        if kinds == {MIREO_UNREACHABLE}:
            raise IntegrationConnectionError(
                f"Mireo's answer didn't come for every vehicle this run reached ({counted}); see the warnings above.")
        server_errors = {status for cause, status in causes if cause == FROM_MIREO and status and status >= 500}
        if kinds <= {FROM_MIREO, MIREO_UNREACHABLE} and all(
                cause == MIREO_UNREACHABLE or (status and status >= 500) for cause, status in causes):
            # Server and connection errors, alone or mixed, may pass: left retryable.
            raise IntegrationBadResponseError(
                f"Mireo answered a server error or didn't answer for every vehicle this run reached ({counted}); "
                "see the warnings above.", status_code=max(server_errors))
        raise IntegrationBadResponseError(
            f"Every vehicle this run reached failed on Mireo's answers ({counted}); see the warnings above.",
            status_code=FINAL_STATUS)


def _prune(sent: Set[int], through: int):
    """Keep only the sent times the next read can see again: those at or after `through` less the overlap."""
    sent.difference_update({moment for moment in sent if moment < through - READ_OVERLAP_SECONDS})


def _in_resume_order(vehicles: List[Vehicle], resume: Optional[str]) -> List[Vehicle]:
    """The vehicles, starting with the one an earlier run didn't finish."""
    ids = [vehicle.id for vehicle in vehicles]
    if resume not in ids:
        return list(vehicles)
    start = ids.index(resume)
    return vehicles[start:] + vehicles[:start]


def _unique(vehicles: List[Vehicle]) -> List[Vehicle]:
    """Each id once: two entries with one id would share a state, and read and send the same positions twice."""
    seen, unique = set(), []
    for vehicle in vehicles:
        if vehicle.id not in seen:
            seen.add(vehicle.id)
            unique.append(vehicle)
    return unique


def _shared_names(vehicles: List[Vehicle]) -> set:
    names: Dict[str, int] = {}
    for vehicle in vehicles:
        names[vehicle.display_name] = names.get(vehicle.display_name, 0) + 1
    return {name for name, count in names.items() if count > 1}


async def _pause(integration_id: str, error: MireoRateLimited) -> IntegrationError:
    """Save a pause, and return the error to end the run with. Saved before the run raises, so Pub/Sub's redeliveries
    of this run find it and end quietly."""
    until = _now() + PAUSE_SECONDS
    try:
        await state_manager.set_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                      {"until": until, "reason": str(error)}, source_id=PAUSE_SOURCE_ID)
    except Exception:
        logger.exception("Could not save the pause (integration %s)", integration_id)
    mapped = _as_integration_error(error)
    message = f"{mapped.message} No run calls Mireo until {_iso(until)} ({PAUSE_SECONDS // 60} min)."
    return type(mapped)(message, status_code=mapped.status_code)


async def _pull_observations(integration_id: str, credentials: Credentials, config: PullObservationsConfig,
                             deadline: float, send_by: float, hard_stop: float) -> dict:
    # A stale pooled connection fails as MireoConnectionError, which is retried on a fresh one.
    async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
        api = _Api(credentials, http, deadline=deadline)
        return await _pull_with(api, integration_id, config, deadline, send_by, hard_stop)


async def _pull_with(api: _Api, integration_id: str, config: PullObservationsConfig, deadline: float,
                     send_by: float, hard_stop: float) -> dict:
    pause = await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, PAUSE_SOURCE_ID)
    paused_until = _paused_until(pause, _now())
    if paused_until is not None:
        # The run that hit the problem logged it; a scheduled run, a redelivery or "Run now" ends quietly.
        logger.info("Integration %s is paused until %s; skipping this run.", integration_id, _iso(paused_until))
        return {"skipped": f"Paused until {_iso(paused_until)}: {pause.get('reason') or 'see the earlier error'}",
                "paused_until": _iso(paused_until)}
    try:
        listed = await api.list_vehicles()
        if pause:
            # A run got through, so the pause is over: clear it, so it isn't read again.
            try:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=PAUSE_SOURCE_ID)
            except Exception:
                logger.exception("Could not clear the ended pause (integration %s)", integration_id)
        if listed.unreadable:
            logger.warning("Skipped %s vehicle entries without an id (integration %s)", listed.unreadable,
                           integration_id)
        vehicles = _unique(list(listed))
        puller = _ObservationsPuller(integration_id, api, config, deadline, send_by, hard_stop)
        puller.shared_names = _shared_names(vehicles)
        resume = (await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, RESUME_SOURCE_ID)).get("vehicle")
        result = await puller.run(_in_resume_order(vehicles, resume))
        return {**result, "vehicle_entries_unreadable": listed.unreadable}
    except MireoRateLimited as e:
        raise await _pause(integration_id, e) from e
    except MireoError as e:
        raise _as_integration_error(e) from e


@action_title("Pull Observations")
@crontab_schedule("*/10 * * * *")  # approved 2026-12-16 (plan.md section 0); v1's script said */20
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    """Pull the positions of every vehicle on the Mireo account into Gundi."""
    credentials = _get_credentials(integration)
    integration_id = str(integration.id)
    locked_at = _clock()
    # Not run on the ephemeral path, where set_if_absent writes nothing and answers False: the runner runs only
    # reference and auth actions there (action_runner.py), and the pull's sends would be refused anyway.
    if not await state_manager.set_if_absent(
            integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=RUN_LOCK_SOURCE_ID,
            ttl_seconds=settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS):
        logger.info("A previous pull for integration %s is still running; skipping this run.", integration_id)
        return {"skipped": "A previous pull for this integration is still running."}
    try:
        deadline, send_by, hard_stop = _deadlines(locked_at)
        return await _pull_observations(integration_id, credentials, action_config, deadline, send_by, hard_stop)
    finally:
        try:
            # Only release the lock while it can't expire before the delete is done; past that, a later run may hold
            # it, and deleting it would let a third run overlap that one.
            release_by = settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS - RUN_LOCK_RELEASE_SECONDS
            if _clock() - locked_at < release_by:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=RUN_LOCK_SOURCE_ID)
        except Exception:
            logger.exception("Could not release the pull lock for integration %s; it expires on its own.",
                             integration_id)
