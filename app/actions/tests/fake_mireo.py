"""A fake Mireo Fleet web API and an in-memory state store, shared by the action tests.

The fake answers the way the live API did in the probe (cdip-integrations/mireo/plan.md section 0, "Probe
results"): GETs with the key as the `api_token` query parameter (a header is refused), 401 for a missing or wrong key,
string vehicle ids, positions oldest first with `utc` in Unix seconds, **the nearest position before and after the
window added as padding**, and HTTP 500 "Invalid argument (Parameter '…')" for a vehicle_id it doesn't know.
"""
import json
from datetime import datetime, timezone
from typing import Dict, List, Optional

import httpx

HOST = "https://fleet.mireo.example.test"
BASE_URL = f"{HOST}/Fleet2009/webAPIServer/"
PATH = "/Fleet2009/webAPIServer/"
TOKEN = "Tok+en/with=reserved&chars%9q"  # characters an unencoded query string would change in transit
NOW = datetime(2026, 12, 16, 8, 0, tzinfo=timezone.utc).timestamp()
MINUTE = 60
HOUR = 3600
DAY = 24 * HOUR


def iso(epoch_s: float) -> str:
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def text(status: int, body: str) -> httpx.Response:
    return httpx.Response(status, text=body, headers={"Content-Type": "text/plain; charset=utf-8"})


class FakeMireo:
    def __init__(self):
        self.vehicles: List[dict] = []
        self.positions: Dict[str, List[dict]] = {}  # vehicle id -> positions as Mireo sends them
        self.failures: Dict[str, list] = {}  # vehicle id or "Vehicles/All" -> answers, the last one repeating
        self.pad = True  # add the nearest position before and after the window, as Mireo does
        self.requests: List[httpx.Request] = []
        self.position_reads: List[tuple] = []  # (vehicle id, utc_from, utc_to)
        self.now = NOW
        self.clock = 0.0
        self.time_runs_out_after: Optional[str] = None  # a vehicle id: once it is read, the run's time is up
        self.clock_jumps_to = 10_000.0

    # Setting up

    def add_vehicle(self, vehicle_id, registration_number="__default__", name="__default__", **fields):
        entry = {"id": str(vehicle_id),
                 "registration_number": f"ZG{vehicle_id}AB" if registration_number == "__default__"
                 else registration_number,
                 "name": f"Truck {vehicle_id}" if name == "__default__" else name,
                 "company_id": 1, "tags": [], "maintenance": [], **fields}
        self.vehicles.append(entry)
        return entry

    def add_position(self, vehicle_id, utc, x=15.97, y=45.81, **fields):
        position = {"utc": utc, "pt": {"x": x, "y": y}, "course": 90, "speed": 40, "distance": 120, **fields}
        self.positions.setdefault(str(vehicle_id), []).append(position)
        return position

    def fail(self, key, *answers):
        """Answer `key` (a vehicle id, or "Vehicles/All") with these, in turn, the last repeating. An answer is an
        HTTP status, an httpx.Response, an exception, or None (answer normally)."""
        self.failures[str(key)] = list(answers)

    # Answering

    def _failure(self, key) -> Optional[httpx.Response]:
        answers = self.failures.get(str(key))
        if not answers:
            return None
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        if answer is None:
            return None
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, httpx.Response):
            return answer
        if answer == 401:
            return text(401, "invalid token")
        if answer == "unknown":
            return text(500, f"Invalid argument (Parameter '{key}')")
        return text(answer, "error")

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        assert request.method == "GET"
        assert request.url.path.startswith(PATH), request.url.path
        path = request.url.path[len(PATH):]
        params = dict(request.url.params)
        token = params.get("api_token")
        if not token:
            return text(401, "no token")
        if token != TOKEN:
            return text(401, "invalid token")
        if path == "Vehicles/All":
            if (failure := self._failure(path)) is not None:
                return failure
            return httpx.Response(200, json=self.vehicles)
        assert path == "Vehicles/Positions", path
        vehicle_id, start, end = params["vehicle_id"], int(params["utc_from"]), int(params["utc_to"])
        self.position_reads.append((vehicle_id, start, end))
        if vehicle_id == self.time_runs_out_after:
            self.clock = self.clock_jumps_to
        if (failure := self._failure(vehicle_id)) is not None:
            return failure
        if vehicle_id not in {v.get("id") for v in self.vehicles} and vehicle_id not in self.positions:
            return text(500, f"Invalid argument (Parameter '{vehicle_id}')")
        rows = [p for p in self.positions.get(vehicle_id, []) if isinstance(p.get("utc"), (int, float))]
        inside = [p for p in rows if start <= p["utc"] <= end]
        if self.pad:
            before = [p for p in rows if p["utc"] < start]
            after = [p for p in rows if p["utc"] > end]
            if before:
                inside.append(max(before, key=lambda p: p["utc"]))
            if after:
                inside.append(min(after, key=lambda p: p["utc"]))
        inside.sort(key=lambda p: p["utc"])
        # Positions without a usable time are served too, as Mireo would send whatever it holds.
        inside += [p for p in self.positions.get(vehicle_id, []) if not isinstance(p.get("utc"), (int, float))]
        return httpx.Response(200, json=inside)


class InMemoryState:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get_state(self, integration_id, action_id, source_id="no-source"):
        return json.loads(json.dumps(self.values.get((integration_id, action_id, source_id), {})))

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        self.values[(integration_id, action_id, source_id)] = json.loads(json.dumps(state))

    async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in self.values:
            return False
        self.values[key] = 1
        self.ttls[key] = ttl_seconds
        return True

    async def delete_state(self, integration_id, action_id, source_id="no-source"):
        self.values.pop((integration_id, action_id, source_id), None)

    def get(self, integration, source_id):
        return self.values.get((str(integration.id), "pull_observations", source_id))

    def vehicle(self, integration, vehicle_id):
        return self.get(integration, f"vehicle:{vehicle_id}") or {}

    async def set_vehicle(self, integration, vehicle_id, **state):
        await self.set_state(str(integration.id), "pull_observations", state, source_id=f"vehicle:{vehicle_id}")
