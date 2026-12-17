"""Tests for the Mireo API client (app/actions/client.py)."""
import traceback
from urllib.parse import quote, quote_plus

import httpx
import pytest
import respx

from app.actions import client
from app.actions.client import (
    MireoAuthError,
    MireoBadResponse,
    MireoConnectionError,
    MireoRateLimited,
    MireoRequestRejected,
    MireoUnknownVehicle,
    Vehicle,
)
from app.actions.tests.fake_mireo import BASE_URL, HOST, NOW, TOKEN, FakeMireo, text

NOW_S = int(NOW)


@pytest.fixture
def api():
    fake = FakeMireo()
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


def leaks(text_: str) -> bool:
    return any(form in text_ for form in (TOKEN, quote(TOKEN, safe=""), quote_plus(TOKEN)))


def everything_about(error: Exception) -> str:
    return "".join(traceback.format_exception(type(error), error, error.__traceback__)) + repr(error)


# Requests

@pytest.mark.asyncio
async def test_the_key_goes_in_the_api_token_query_parameter_encoded(api):
    api.add_vehicle(101)
    await client.list_vehicles(BASE_URL, TOKEN)
    request = api.requests[0]
    assert request.url.params["api_token"] == TOKEN  # survives "+", "/", "=", "&" and "%" in transit
    assert "authorization" not in {key.lower() for key in request.headers}


@pytest.mark.asyncio
@pytest.mark.parametrize("base_url", [BASE_URL, BASE_URL.rstrip("/")])
async def test_paths_are_appended_with_or_without_a_trailing_slash(api, base_url):
    api.add_vehicle(101)
    await client.list_vehicles(base_url, TOKEN)
    assert api.requests[0].url.path == "/Fleet2009/webAPIServer/Vehicles/All"


@pytest.mark.asyncio
async def test_positions_are_asked_for_by_vehicle_and_whole_seconds(api):
    api.add_vehicle(101)
    await client.read_positions(BASE_URL, TOKEN, "101", NOW_S - 600.7, NOW_S)
    params = api.requests[0].url.params
    assert (params["vehicle_id"], params["utc_from"], params["utc_to"]) == ("101", str(NOW_S - 601), str(NOW_S))


# Parsing

@pytest.mark.asyncio
async def test_a_vehicle_list_is_read_with_string_ids_and_trimmed_names(api):
    api.add_vehicle(101, registration_number=" ZG123AB ", name="Patrol 1")
    api.vehicles.append({"id": 102, "registration_number": None, "name": None})
    api.vehicles.append({"registration_number": "NOID"})
    api.vehicles.append("not an object")
    vehicles = await client.list_vehicles(BASE_URL, TOKEN)
    assert list(vehicles) == [Vehicle("101", "ZG123AB", "Patrol 1"), Vehicle("102", None, None)]
    assert vehicles.unreadable == 2


@pytest.mark.parametrize("registration_number, name, expected", [
    ("ZG123AB", "Patrol 1", "ZG123AB - Patrol 1"),  # as v1
    (None, "Patrol 1", "Patrol 1"),
    ("ZG123AB", None, "ZG123AB"),
    (None, None, "101"),
])
def test_the_subject_name_is_v1s_from_the_parts_filled_in(registration_number, name, expected):
    assert Vehicle("101", registration_number, name).display_name == expected


@pytest.mark.asyncio
async def test_a_position_keeps_v1s_additional_and_whole_seconds(api):
    api.add_vehicle(101)
    api.add_position(101, NOW_S - 60, x=15.97, y=45.81)
    api.add_position(101, NOW_S - 30.9)
    positions = await client.read_positions(BASE_URL, TOKEN, "101", NOW_S - 600, NOW_S)
    assert positions[0].utc == NOW_S - 60 and (positions[0].latitude, positions[0].longitude) == (45.81, 15.97)
    assert positions[0].additional == {"course": 90, "speed": 40, "distance": 120}
    assert positions[1].utc == NOW_S - 31


@pytest.mark.parametrize("item", [
    {"pt": {"x": 1, "y": 1}},  # no utc (v1: KeyError)
    {"utc": 1765872000, "pt": None},  # v1: AttributeError
    {"utc": 1765872000},
    {"utc": 1765872000000, "pt": {"x": 1, "y": 1}},  # milliseconds (v1: ValueError)
    {"utc": "soon", "pt": {"x": 1, "y": 1}},
    {"utc": True, "pt": {"x": 1, "y": 1}},
    {"utc": 1765872000, "pt": {"x": "a", "y": 1}},
    {"utc": 1765872000, "pt": {"x": float("nan"), "y": 1}},
    "not an object",
])
def test_a_position_without_a_usable_time_or_point_is_unreadable(item):
    positions = client.parse_positions([item])
    assert not positions and positions.unreadable == 1 and positions.sample


# Errors

@pytest.mark.asyncio
@pytest.mark.parametrize("answer, error", [
    (401, MireoAuthError),
    (429, MireoRateLimited),
    ("unknown", MireoUnknownVehicle),
    (500, MireoRequestRejected),
    (503, MireoRequestRejected),
    (404, MireoRequestRejected),
    (text(200, "<html>maintenance</html>"), MireoBadResponse),
    (httpx.Response(200, json={"vehicles": []}), MireoBadResponse),
])
async def test_each_answer_raises_its_own_error(api, answer, error):
    api.add_vehicle(101)
    api.fail("101", answer)
    with pytest.raises(error):
        await client.read_positions(BASE_URL, TOKEN, "101", NOW_S - 600, NOW_S)


@pytest.mark.asyncio
async def test_a_wrong_key_is_an_auth_error(api):
    with pytest.raises(MireoAuthError) as raised:
        await client.list_vehicles(BASE_URL, "wrong")
    assert raised.value.status_code == 401 and "invalid token" in str(raised.value)


@pytest.mark.asyncio
async def test_an_unknown_vehicle_is_told_from_another_server_error(api):
    with pytest.raises(MireoUnknownVehicle):
        await client.read_positions(BASE_URL, TOKEN, "999999999", NOW_S - 600, NOW_S)


@pytest.mark.asyncio
@pytest.mark.parametrize("exception, unreachable, invalid_url", [
    (httpx.ConnectError("refused"), True, False),
    (httpx.ConnectTimeout("slow"), True, False),
    (httpx.ReadTimeout("slow"), False, False),
    (httpx.RemoteProtocolError("broken"), False, False),
])
async def test_a_connection_failure_is_a_connection_error(api, exception, unreachable, invalid_url):
    api.fail("Vehicles/All", exception)
    with pytest.raises(MireoConnectionError) as raised:
        await client.list_vehicles(BASE_URL, TOKEN)
    assert (raised.value.unreachable, raised.value.invalid_url) == (unreachable, invalid_url)


@pytest.mark.asyncio
async def test_an_unusable_url_is_an_invalid_url_error():
    with pytest.raises(MireoConnectionError) as raised:
        await client.list_vehicles("ftp://fleet.mireo.example.test/", TOKEN)
    assert raised.value.invalid_url


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    401, 429, "unknown", 503, httpx.ConnectError("refused"), httpx.ReadTimeout("slow"),
    text(200, "not json"), text(503, f"echo {TOKEN}"), text(401, f"invalid token {TOKEN}"),
    text(503, f"echo {quote(TOKEN, safe='')}"), text(401, f"invalid token {quote_plus(TOKEN)}"),
    text(503, f"<p>GET /Vehicles/Positions?vehicle_id=101&api_token={quote(TOKEN)}</p>"),
])
async def test_no_error_carries_the_key_or_the_request(api, answer):
    api.add_vehicle(101)
    api.fail("101", answer)
    with pytest.raises(client.MireoError) as raised:
        await client.read_positions(BASE_URL, TOKEN, "101", NOW_S - 600, NOW_S)
    error = raised.value
    assert not leaks(everything_about(error)) and not leaks(str(vars(error)))
    assert error.__cause__ is None and error.__context__ is None  # no httpx error, which holds the URL


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 503])
async def test_no_part_of_an_echoed_key_crossing_the_cut_is_kept(api, status):
    api.add_vehicle(101)
    api.fail("101", text(status, "x" * (client.SAMPLE_LENGTH - 5) + TOKEN))
    with pytest.raises(client.MireoError) as raised:
        await client.read_positions(BASE_URL, TOKEN, "101", NOW_S - 600, NOW_S)
    assert TOKEN[:5] not in everything_about(raised.value)


@pytest.mark.asyncio
async def test_any_api_token_value_echoed_is_masked(api):
    api.add_vehicle(101)
    api.fail("101", text(503, "GET /Vehicles/All?api_token=some-other-form-of-it&x=1 failed"))
    with pytest.raises(client.MireoRequestRejected) as raised:
        await client.read_positions(BASE_URL, TOKEN, "101", NOW_S - 600, NOW_S)
    assert "some-other-form-of-it" not in str(raised.value) and "&x=1 failed" in str(raised.value)
