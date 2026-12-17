"""Tests for the Pull Observations action.

The fake Mireo API is in fake_mireo.py, and pads every window with the nearest position before and after it, as the
live API does.
"""
import logging
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import quote, quote_plus

import httpx
import pytest
import respx
from gundi_client_v2.errors import AuthenticationError, GundiAPIError
from pydantic import SecretStr

from app.actions import handlers
from app.actions.configurations import PullObservationsConfig
from app.actions.tests.fake_mireo import BASE_URL, DAY, HOST, HOUR, MINUTE, NOW, TOKEN, FakeMireo, InMemoryState, iso
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
)
from app.services.retry_policies import is_retryable_failure

NOW_S = int(NOW)
OVERLAP = handlers.READ_OVERLAP_SECONDS


# Fixtures

@pytest.fixture(autouse=True)
def no_retry_waits(mocker):
    """No waits between tries, keeping each call's own number of tries (stamina.set_testing would override it)."""
    mocker.patch.dict(handlers.RETRY_WAIT, {"wait_initial": 0, "wait_max": 0, "wait_jitter": 0})


@pytest.fixture
def api(mocker):
    fake = FakeMireo()
    mocker.patch.object(handlers, "_clock", side_effect=lambda: fake.clock)
    mocker.patch.object(handlers, "_now", side_effect=lambda: fake.now)

    async def sleep(seconds):  # the run's waits pass on the fake clock, at once
        fake.sleeps.append(seconds)
        fake.clock += seconds
    fake.sleeps = []
    mocker.patch.object(handlers, "_sleep", side_effect=sleep)
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


@pytest.fixture
def state(mocker):
    store = InMemoryState()
    mocker.patch.object(handlers, "state_manager", store)
    return store


@pytest.fixture
def sent(mocker):
    return mocker.patch.object(handlers, "send_observations_to_gundi", new_callable=AsyncMock, return_value={})


@pytest.fixture
def warnings(mocker):
    return mocker.patch.object(handlers, "log_action_activity", new_callable=AsyncMock)


@pytest.fixture(autouse=True)
def activity(mocker):
    return mocker.patch("app.services.activity_logger.publish_event", new_callable=AsyncMock)


@pytest.fixture
def integration():
    return SimpleNamespace(id=uuid.uuid4(), base_url="https://ignored.example.test/",
                           configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"),
                                                           data={"api_token": TOKEN, "endpoint": BASE_URL})])


async def pull(integration, **config):
    return await handlers.action_pull_observations(integration=integration,
                                                   action_config=PullObservationsConfig(**config))


async def read_up_to(state, integration, *vehicle_ids, at=NOW_S - 10 * MINUTE, last=None, sent=()):
    """Vehicles last read up to `at` (10 minutes ago by default), their newest position at `last` (default: `at`)."""
    for vehicle_id in vehicle_ids:
        await state.set_vehicle(integration, vehicle_id, read_to=at, last_position=at if last is None else last,
                                sent=list(sent))


def observations(sent):
    return [o for call in sent.call_args_list for o in call.kwargs["observations"]]


def sent_times(sent, source=None):
    return [o["recorded_at"] for o in observations(sent) if source is None or o["source"] == source]


def titles(warnings):
    return [call.kwargs["title"] for call in warnings.call_args_list]


def reads(api, vehicle_id=None):
    return [(v, start, end) for v, start, end in api.position_reads if vehicle_id is None or v == str(vehicle_id)]


def gundi_error(status=400):
    return GundiAPIError(status, "rejected")


# Which positions are read

@pytest.mark.asyncio
async def test_the_first_run_reads_the_lookback_in_one_request_and_sends_v1s_observation(api, state, sent,
                                                                                         integration):
    api.add_vehicle(101, registration_number="ZG123AB", name="Patrol 1")
    api.add_position(101, NOW_S - 2 * DAY)
    api.add_position(101, NOW_S - 4 * DAY)  # before the 3-day lookback: Mireo's padding, dropped

    result = await pull(integration)

    assert reads(api) == [("101", NOW_S - 3 * DAY, NOW_S)]
    assert observations(sent) == [{
        "source": "101", "source_name": "ZG123AB - Patrol 1", "subject_type": "truck", "type": "tracking-device",
        "recorded_at": iso(NOW_S - 2 * DAY), "location": {"lat": 45.81, "lon": 15.97},
        "additional": {"course": 90, "speed": 40, "distance": 120}}]
    assert result["observations_sent"] == 1 and result["dropped"]["outside_window"] == 1
    assert state.vehicle(integration, 101)["read_to"] == NOW_S
    assert state.vehicle(integration, 101)["last_position"] == NOW_S - 2 * DAY


@pytest.mark.asyncio
async def test_the_connections_subject_type_and_lookback_are_used(api, state, sent, integration):
    api.add_vehicle(101)
    api.add_position(101, NOW_S - 6 * DAY)
    await pull(integration, initial_lookback_days=7, subject_type="Car")
    assert reads(api) == [("101", NOW_S - 7 * DAY, NOW_S)]
    assert [o["subject_type"] for o in observations(sent)] == ["car"]


@pytest.mark.asyncio
async def test_each_vehicle_is_read_from_its_own_cursor(api, state, sent, integration):
    """V1 last sent at 10:00 and V2 at 08:00, both read up to 10:10; the run at 10:20 reads V1 from 09:30, V2 from
    07:30 (the feature's example, with now = 10:20)."""
    for vehicle_id in (101, 102):
        api.add_vehicle(vehicle_id)
    await read_up_to(state, integration, 101, at=NOW_S - 10 * MINUTE, last=NOW_S - 20 * MINUTE)
    await read_up_to(state, integration, 102, at=NOW_S - 10 * MINUTE, last=NOW_S - 140 * MINUTE)
    await pull(integration)
    assert sorted(reads(api)) == [("101", NOW_S - 50 * MINUTE, NOW_S), ("102", NOW_S - 170 * MINUTE, NOW_S)]


@pytest.mark.asyncio
async def test_a_backlog_uploaded_after_a_long_silence_is_sent(api, state, sent, integration):
    """Silent from 07:00, read up to 10:00; at 10:15 it uploads 07:05 to 09:40. v1 skipped these for good once any
    vehicle had a newer position; a read_to-only cursor would too, past the 30 min overlap."""
    api.add_vehicle(101)
    silent_from = NOW_S - 3 * HOUR
    await read_up_to(state, integration, 101, at=NOW_S - 20 * MINUTE, last=silent_from)
    backlog = [silent_from + 5 * MINUTE + i * 15 * MINUTE for i in range(10)]
    for utc in backlog:
        api.add_position(101, utc)

    await pull(integration)

    assert reads(api) == [("101", silent_from - OVERLAP, NOW_S)]
    assert sent_times(sent) == [iso(utc) for utc in backlog]
    assert state.vehicle(integration, 101)["last_position"] == backlog[-1]


@pytest.mark.asyncio
async def test_known_gap_a_backlog_older_than_a_newer_position_already_sent_is_not_read(api, state, sent,
                                                                                         integration):
    api.add_vehicle(101)
    await read_up_to(state, integration, 101, at=NOW_S - 10 * MINUTE, last=NOW_S - 10 * MINUTE)
    api.add_position(101, NOW_S - 2 * HOUR)  # uploaded only now, older than last_position less the overlap
    api.pad = False
    await pull(integration)
    assert not observations(sent)


@pytest.mark.asyncio
async def test_a_parked_vehicle_costs_one_request_and_sends_nothing(api, state, sent, integration):
    api.add_vehicle(101)
    api.add_position(101, NOW_S - 6 * DAY)
    await read_up_to(state, integration, 101, at=NOW_S - 10 * MINUTE, last=NOW_S - 6 * DAY, sent=[NOW_S - 6 * DAY])

    result = await pull(integration)

    assert reads(api) == [("101", NOW_S - 6 * DAY - OVERLAP, NOW_S)]
    assert not observations(sent) and result["dropped"]["already_sent"] == 1


@pytest.mark.asyncio
async def test_no_vehicle_is_read_further_back_than_seven_days(api, state, sent, integration):
    api.add_vehicle(101)
    await read_up_to(state, integration, 101, at=NOW_S - 30 * DAY, last=NOW_S - 30 * DAY)
    await pull(integration)
    assert reads(api) == [("101", NOW_S - 7 * DAY, NOW_S)]


@pytest.mark.asyncio
async def test_the_overlap_sends_nothing_twice_and_mireos_padding_is_dropped(api, state, sent, integration):
    api.add_vehicle(101)
    for minutes in (40, 20, 5):
        api.add_position(101, NOW_S - minutes * MINUTE)
    await pull(integration)
    first = sent_times(sent)
    sent.reset_mock()
    api.add_position(101, NOW_S + 2 * MINUTE)  # just after this run's window: padding now, read next run
    api.now += 10 * MINUTE
    api.add_position(101, NOW_S + 9 * MINUTE)

    result = await pull(integration)

    assert first == [iso(NOW_S - m * MINUTE) for m in (40, 20, 5)]
    assert sent_times(sent) == [iso(NOW_S + 2 * MINUTE), iso(NOW_S + 9 * MINUTE)]
    assert result["dropped"]["already_sent"] == 2  # -20 and -5 min: inside the overlap, sent last run


@pytest.mark.asyncio
async def test_a_window_with_nothing_in_it_sends_mireos_padding_never(api, state, sent, integration):
    api.add_vehicle(101)
    api.add_position(101, NOW_S - 2 * HOUR)
    await read_up_to(state, integration, 101, at=NOW_S - 10 * MINUTE, last=NOW_S - 10 * MINUTE)
    result = await pull(integration)
    assert not observations(sent) and result["dropped"]["outside_window"] == 1


@pytest.mark.asyncio
async def test_several_positions_with_the_same_time_are_sent_once(api, state, sent, integration):
    api.add_vehicle(101)
    for course in (10, 20, 30):
        api.add_position(101, NOW_S - 5 * MINUTE, course=course)
    result = await pull(integration)
    assert sent_times(sent) == [iso(NOW_S - 5 * MINUTE)] and result["dropped"]["duplicate"] == 2


@pytest.mark.asyncio
async def test_a_run_with_no_positions_completes(api, state, sent, integration):
    api.add_vehicle(101)
    result = await pull(integration)
    assert not observations(sent) and result["observations_sent"] == 0
    assert state.vehicle(integration, 101)["read_to"] == NOW_S and "last_position" not in state.vehicle(integration,
                                                                                                         101)


@pytest.mark.asyncio
async def test_an_account_with_no_vehicles_completes(api, state, sent, integration):
    assert (await pull(integration))["vehicles"] == 0


@pytest.mark.asyncio
async def test_a_position_far_in_the_future_is_skipped_and_holds_nothing_back(api, state, sent, integration):
    api.add_vehicle(101)
    api.add_position(101, NOW_S - 5 * MINUTE)
    api.add_position(101, NOW_S + 10 * MINUTE)
    result = await pull(integration)
    assert sent_times(sent) == [iso(NOW_S - 5 * MINUTE)] and result["dropped"]["in_the_future"] == 1
    assert state.vehicle(integration, 101)["read_to"] == NOW_S
    assert state.vehicle(integration, 101)["last_position"] == NOW_S - 5 * MINUTE


# Catching up, and running out of time

@pytest.mark.asyncio
async def test_a_long_backlog_is_sent_oldest_first_in_batches_saving_progress(api, state, sent, integration):
    api.add_vehicle(101)
    times = [NOW_S - 3 * DAY + i * MINUTE for i in range(450)]
    for utc in times:
        api.add_position(101, utc)
    await pull(integration)
    assert [len(call.kwargs["observations"]) for call in sent.call_args_list] == [200, 200, 50]
    assert sent_times(sent) == [iso(utc) for utc in times]


@pytest.mark.asyncio
async def test_a_run_out_of_time_resumes_from_the_last_batch_gundi_accepted(api, state, sent, integration, mocker):
    api.add_vehicle(101)
    times = [NOW_S - 3 * DAY + i * MINUTE for i in range(450)]
    for utc in times:
        api.add_position(101, utc)
    calls = {"n": 0}

    async def accept_then_time_up(**kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            api.clock = 10_000.0  # past send-by: the third batch isn't sent
        return {}
    sent.side_effect = accept_then_time_up

    result = await pull(integration)

    assert result["vehicles_left_for_next_run"] == 1
    saved = state.vehicle(integration, 101)
    assert saved["read_to"] == saved["last_position"] == times[399]
    # Next run: read from the last accepted position less the overlap, and only the rest is sent.
    sent.reset_mock(side_effect=True)
    api.clock = 0.0
    api.position_reads.clear()
    # The lock is kept when a run ends past its release time; it would expire on its own.
    await state.delete_state(str(integration.id), "pull_observations", source_id=handlers.RUN_LOCK_SOURCE_ID)
    await pull(integration)
    assert reads(api) == [("101", times[399] - OVERLAP, NOW_S)]
    assert sent_times(sent) == [iso(utc) for utc in times[400:]]


@pytest.mark.asyncio
async def test_vehicles_not_reached_are_read_first_next_run(api, state, sent, integration):
    for vehicle_id in (101, 102, 103, 104, 105, 106):
        api.add_vehicle(vehicle_id)
    await read_up_to(state, integration, 101, 102, 103, 104, 105, 106)
    api.time_runs_out_after = "101"
    await pull(integration)
    # Time ran out once 101 was read: no other vehicle is read, and the next run starts with the first not finished.
    assert state.get(integration, handlers.RESUME_SOURCE_ID) == {"vehicle": "102"}
    assert [v for v, _, _ in reads(api)] == ["101"]
    api.time_runs_out_after = None
    api.clock = 0.0
    api.position_reads.clear()
    await state.delete_state(str(integration.id), "pull_observations", source_id=handlers.RUN_LOCK_SOURCE_ID)
    await pull(integration)
    assert [v for v, _, _ in reads(api)][:1] == ["102"]


@pytest.mark.asyncio
async def test_a_pull_already_running_is_not_overlapped(api, state, sent, integration):
    await state.set_if_absent(str(integration.id), "pull_observations", ttl_seconds=60,
                              source_id=handlers.RUN_LOCK_SOURCE_ID)
    result = await pull(integration)
    assert "still running" in result["skipped"] and not api.requests


# Damaged saved state

@pytest.mark.asyncio
@pytest.mark.parametrize("saved, start", [
    ("not an object", NOW_S - 3 * DAY),
    ({"read_to": "yesterday"}, NOW_S - 3 * DAY),
    ({"read_to": True, "last_position": None}, NOW_S - 3 * DAY),
    ({"read_to": NOW_S + 2 * DAY}, NOW_S - OVERLAP),  # clamped to now
    ({"read_to": NOW_S - HOUR, "last_position": "x", "sent": "nope"}, NOW_S - HOUR - OVERLAP),
])
async def test_damaged_state_resets_or_clamps_and_doesnt_crash(api, state, sent, integration, saved, start):
    api.add_vehicle(101)
    await state.set_state(str(integration.id), "pull_observations", saved, source_id="vehicle:101")
    await pull(integration)
    assert reads(api) == [("101", start, NOW_S)]


# Transformation and bad data

@pytest.mark.asyncio
@pytest.mark.parametrize("registration_number, name, source_name", [
    (None, "Patrol 1", "Patrol 1"), ("ZG123AB", None, "ZG123AB"), (None, None, "101"), ("  ", "", "101"),
])
async def test_a_vehicle_with_part_of_its_name_missing_is_still_sent(api, state, sent, integration,
                                                                     registration_number, name, source_name):
    api.add_vehicle(101, registration_number=registration_number, name=name)
    api.add_position(101, NOW_S - 5 * MINUTE)
    await pull(integration)
    assert [o["source_name"] for o in observations(sent)] == [source_name]


@pytest.mark.asyncio
async def test_bad_data_is_skipped_and_counted_and_the_rest_is_sent(api, state, sent, integration):
    api.add_vehicle(101)
    api.vehicles.append({"registration_number": "NOID", "name": "no id"})
    good = NOW_S - 5 * MINUTE
    api.add_position(101, good)
    api.add_position(101, NOW_S - 6 * MINUTE, x=0, y=0)
    api.add_position(101, NOW_S - 7 * MINUTE, y=95)
    api.add_position(101, NOW_S - 8 * MINUTE, x=200)
    api.positions["101"].append({"pt": {"x": 1, "y": 1}})  # no utc
    api.positions["101"].append({"utc": (NOW_S - 9 * MINUTE) * 1000, "pt": {"x": 1, "y": 1}})  # milliseconds

    result = await pull(integration)

    assert sent_times(sent) == [iso(good)]
    assert result["dropped"]["zero_position"] == 1 and result["dropped"]["out_of_range"] == 2
    assert result["unreadable_positions"] == 2 and result["vehicle_entries_unreadable"] == 1


# Errors

@pytest.mark.asyncio
async def test_a_refused_key_ends_the_run_final_without_a_pause(api, state, sent, integration):
    api.fail("Vehicles/All", 401)
    with pytest.raises(IntegrationAuthError) as raised:
        await pull(integration)
    assert raised.value.status_code == 401 and not is_retryable_failure(raised.value)  # Mireo's status, still final
    assert "API token" in str(raised.value)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None
    assert len(api.requests) == 1


@pytest.mark.asyncio
async def test_a_key_revoked_mid_run_stops_the_run_not_each_vehicle(api, state, sent, integration):
    for vehicle_id in (101, 102, 103, 104, 105):
        api.add_vehicle(vehicle_id)
        api.fail(vehicle_id, 401)
    await read_up_to(state, integration, 101, 102, 103, 104, 105)
    with pytest.raises(IntegrationAuthError) as raised:
        await pull(integration)
    assert raised.value.status_code == 401
    assert len(reads(api)) <= handlers.VEHICLE_CONCURRENCY  # no vehicle after the workers' first reads
    assert not any(state.vehicle(integration, v).get("failures") for v in (101, 102, 103, 104, 105))


@pytest.mark.asyncio
async def test_a_rate_limit_saves_a_pause_and_later_runs_skip(api, state, sent, integration):
    api.fail("Vehicles/All", 429)
    with pytest.raises(IntegrationRateLimitError) as raised:
        await pull(integration)
    assert is_retryable_failure(raised.value)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)["until"] == NOW_S + 15 * MINUTE
    api.requests.clear()
    result = await pull(integration)
    assert "Paused until" in result["skipped"] and not api.requests


@pytest.mark.asyncio
async def test_a_run_after_the_pause_clears_it(api, state, sent, integration):
    await state.set_state(str(integration.id), "pull_observations", {"until": NOW_S - 1, "reason": "x"},
                          source_id=handlers.PAUSE_SOURCE_ID)
    await pull(integration)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_vehicle_mireo_doesnt_know_fails_alone_without_a_retry(api, state, sent, integration, warnings):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, "unknown")
    api.add_position(101, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 101, 102)

    result = await pull(integration)

    assert sent_times(sent) == [iso(NOW_S - 5 * MINUTE)] and result["vehicles_skipped"] == 1
    assert len(reads(api, 102)) == 1
    assert titles(warnings) == ["1 vehicle can't be pulled"]  # reported at once: it won't pass on its own


@pytest.mark.asyncio
async def test_a_server_error_on_one_vehicle_is_retried_twice_then_that_vehicle_fails(api, state, sent,
                                                                                     integration, warnings):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, 503)
    api.add_position(101, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 101, 102)

    result = await pull(integration)

    assert len(reads(api, 102)) == handlers.POSITIONS_ATTEMPTS
    assert sent_times(sent) == [iso(NOW_S - 5 * MINUTE)] and result["vehicles_skipped"] == 1
    assert state.vehicle(integration, 102)["failures"] == 1
    assert state.vehicle(integration, 102)["read_to"] == NOW_S - 10 * MINUTE  # read again from there next run
    assert len(warnings.call_args_list) == 1 and titles(warnings)[0].startswith("Could not read 1 vehicle")


@pytest.mark.asyncio
async def test_a_server_error_on_the_vehicle_list_is_retried_three_times_then_redelivered(api, state, sent,
                                                                                          integration):
    api.fail("Vehicles/All", 503)
    with pytest.raises(IntegrationBadResponseError) as raised:
        await pull(integration)
    assert raised.value.status_code == 503 and is_retryable_failure(raised.value)
    assert len(api.requests) == handlers.VEHICLE_LIST_ATTEMPTS


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, redelivered", [
    (httpx.Response(200, text="<html>maintenance</html>"), False),  # unreadable: final, not retried by default
    (httpx.Response(200, json={"vehicles": []}), False),
    (httpx.Response(404, text="nope"), False),
    (httpx.ConnectError("refused"), True),
])
async def test_the_vehicle_list_failing_is_an_error_final_only_when_it_will_repeat(api, state, sent, integration,
                                                                                    answer, redelivered):
    api.fail("Vehicles/All", answer)
    with pytest.raises(IntegrationError) as raised:
        await pull(integration)
    assert is_retryable_failure(raised.value) is redelivered


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, error, redelivered", [
    (503, IntegrationBadResponseError, True),
    ("unknown", IntegrationBadResponseError, False),
    (httpx.ReadTimeout("slow"), IntegrationConnectionError, True),
])
async def test_every_vehicle_failing_ends_the_run_in_an_error(api, state, sent, integration, answer, error,
                                                             redelivered):
    for vehicle_id in (101, 102):
        api.add_vehicle(vehicle_id)
        api.fail(vehicle_id, answer)
    await read_up_to(state, integration, 101, 102)
    with pytest.raises(error) as raised:
        await pull(integration)
    assert is_retryable_failure(raised.value) is redelivered


@pytest.mark.asyncio
async def test_timeouts_and_server_errors_together_leave_the_run_retryable(api, state, sent, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(101, httpx.ReadTimeout("slow"))
    api.fail(102, 503)
    await read_up_to(state, integration, 101, 102)
    with pytest.raises(IntegrationBadResponseError) as raised:
        await pull(integration)
    assert raised.value.status_code == 503 and is_retryable_failure(raised.value)


@pytest.mark.asyncio
async def test_a_connection_error_on_one_vehicle_fails_only_that_vehicle(api, state, sent, integration):
    for vehicle_id in (101, 102, 103, 104, 105):
        api.add_vehicle(vehicle_id)
        api.add_position(vehicle_id, NOW_S - 5 * MINUTE)
    api.fail(101, httpx.ConnectTimeout("no answer"))
    await read_up_to(state, integration, 101, 102, 103, 104, 105)

    result = await pull(integration)

    assert len(reads(api, 101)) == handlers.POSITIONS_ATTEMPTS
    assert result["vehicles_skipped"] == 1 and sorted({o["source"] for o in observations(sent)}) == [
        "102", "103", "104", "105"]


@pytest.mark.asyncio
async def test_vehicles_failing_now_and_then_are_reported_once_a_day(api, state, sent, integration, warnings):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await read_up_to(state, integration, 101, 102)
    for _ in range(4):  # 102 fails a run (both tries), then recovers, and again: its failures never add up
        api.fail(102, 503, 503, None)
        await pull(integration)
        await pull(integration)
        assert "failures" not in state.vehicle(integration, 102)
    assert sum(title.startswith("Could not read") for title in titles(warnings)) == 1


@pytest.mark.asyncio
async def test_vehicles_that_failed_are_reported_when_redis_cant_say_if_they_were(api, state, sent, integration,
                                                                                  warnings, mocker):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, 503)
    await read_up_to(state, integration, 101, 102)
    real = state.set_if_absent

    async def broken_for_reports(integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        if source_id == handlers.FAILED_THIS_RUN_REPORT_SOURCE_ID:
            raise ConnectionError("redis down")
        return await real(integration_id, action_id, ttl_seconds=ttl_seconds, source_id=source_id)
    mocker.patch.object(state, "set_if_absent", side_effect=broken_for_reports)
    await pull(integration)
    assert titles(warnings)[0].startswith("Could not read 1 vehicle")


@pytest.mark.asyncio
async def test_failed_vehicles_not_published_are_reported_next_run(api, state, sent, integration, warnings):
    """Marked reported only once published: a warning that couldn't be published isn't held back for a day."""
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, 503)
    await read_up_to(state, integration, 101, 102)
    warnings.side_effect = [RuntimeError("pubsub down")]
    await pull(integration)
    assert state.values.get((str(integration.id), "pull_observations", handlers.FAILED_THIS_RUN_REPORT_SOURCE_ID)) \
        is None
    warnings.side_effect = None
    await pull(integration)
    assert sum(title.startswith("Could not read 1 vehicle") for title in titles(warnings)) == 2  # tried, then sent


@pytest.mark.asyncio
async def test_failed_vehicles_are_reported_when_redis_cant_be_read(api, state, sent, integration, warnings,
                                                                    mocker):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, 503)
    await read_up_to(state, integration, 101, 102)
    real = state.get_state

    async def broken_for_reports(integration_id, action_id, source_id="no-source"):
        if source_id == handlers.FAILED_THIS_RUN_REPORT_SOURCE_ID:
            raise ConnectionError("redis down")
        return await real(integration_id, action_id, source_id=source_id)
    mocker.patch.object(state, "get_state", side_effect=broken_for_reports)
    await pull(integration)
    assert titles(warnings)[0].startswith("Could not read 1 vehicle")


@pytest.mark.asyncio
async def test_a_vehicle_failing_runs_in_a_row_is_reported_once_a_day(api, state, sent, integration, warnings):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, 503)
    await read_up_to(state, integration, 101, 102)
    for _ in range(handlers.FAILED_RUNS_BEFORE_DAILY_REPORT + 3):
        await pull(integration)
    assert titles(warnings).count("1 vehicle can't be pulled") == 1


# Positions Gundi refuses

@pytest.mark.asyncio
async def test_a_batch_gundi_refuses_is_split_and_only_the_bad_position_is_skipped(api, state, sent, integration):
    api.add_vehicle(101)
    times = [NOW_S - (10 - i) * MINUTE for i in range(8)]
    for utc in times:
        api.add_position(101, utc)
    await read_up_to(state, integration, 101, at=NOW_S - 11 * MINUTE)
    bad = iso(times[3])

    async def refuse_the_bad_one(observations, integration_id):
        if any(o["recorded_at"] == bad for o in observations):
            raise gundi_error(422)
        return {}
    sent.side_effect = refuse_the_bad_one

    result = await pull(integration)

    accepted = [o["recorded_at"] for call in sent.call_args_list for o in call.kwargs["observations"]
                if bad not in [x["recorded_at"] for x in call.kwargs["observations"]]]
    assert sorted(accepted) == sorted(iso(t) for t in times if iso(t) != bad)
    assert result["observations_rejected"] == 1
    assert state.vehicle(integration, 101)["last_position"] == times[-1]


@pytest.mark.asyncio
async def test_if_gundi_refuses_everything_nothing_is_skipped_and_no_cursor_moves(api, state, sent, integration):
    api.add_vehicle(101)
    for minutes in (8, 6, 4):
        api.add_position(101, NOW_S - minutes * MINUTE)
    await read_up_to(state, integration, 101)
    before = state.vehicle(integration, 101)
    sent.side_effect = gundi_error(400)

    with pytest.raises(IntegrationError) as raised:
        await pull(integration)

    # Not redelivered: a refusal repeats at once. The next scheduled run sends the same positions.
    assert type(raised.value) is IntegrationError and not is_retryable_failure(raised.value)

    after = state.vehicle(integration, 101)
    assert (after["read_to"], after["last_position"], after["sent"]) == \
        (before["read_to"], before["last_position"], before["sent"])
    # Next run sends the same positions.
    sent.side_effect = None
    sent.return_value = {}
    sent.reset_mock()
    await pull(integration)
    assert sent_times(sent) == [iso(NOW_S - m * MINUTE) for m in (8, 6, 4)]


# Logging

TOKEN_FORMS = (TOKEN, quote(TOKEN, safe=""), quote_plus(TOKEN), f"'api_token': '{TOKEN}'")


def everything_logged(caplog, warnings, activity, state) -> str:
    """Log messages with every field of their records (stamina puts a retried function's arguments in `extra`),
    warnings, activity events and the saved state."""
    return "".join(caplog.text + str([vars(record) for record in caplog.records]) + str(warnings.call_args_list)
                   + str(activity.call_args_list) + str(state.values))


@pytest.mark.asyncio
async def test_the_key_never_reaches_a_log_a_warning_or_the_state(api, state, sent, warnings, activity, integration,
                                                                  caplog):
    caplog.set_level(logging.DEBUG)
    for vehicle_id in (101, 102, 103):
        api.add_vehicle(vehicle_id)
    api.add_position(101, NOW_S - 5 * MINUTE)
    api.positions["101"].append({"utc": "bad", "pt": {}})
    api.fail(102, 503)
    api.fail(103, httpx.ReadTimeout("slow"))
    await read_up_to(state, integration, 101, 102, 103)

    await pull(integration)

    logged = everything_logged(caplog, warnings, activity, state)
    for form in TOKEN_FORMS:
        assert form not in logged
    assert "api_token" not in caplog.text  # not even the parameter's name: no query string is logged
    # httpx's request lines are kept, without a query string.
    assert "HTTP Request: GET https://fleet.mireo.example.test/Fleet2009/webAPIServer/Vehicles/All" in caplog.text


@pytest.mark.asyncio
async def test_a_run_adds_at_most_three_warnings(api, state, sent, warnings, integration):
    for vehicle_id in range(101, 110):
        api.add_vehicle(vehicle_id)
        api.add_position(vehicle_id, NOW_S - 5 * MINUTE)
        api.positions[str(vehicle_id)].append({"utc": None, "pt": None})
    for vehicle_id in (101, 102, 103):
        api.fail(vehicle_id, 503)
    api.fail(104, "unknown")
    await read_up_to(state, integration, *range(101, 110))
    await pull(integration)
    assert len(warnings.call_args_list) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("where, answer", [
    ("Vehicles/All", 401), ("Vehicles/All", 429), ("Vehicles/All", 503), ("101", 401), ("101", 429),
    ("101", httpx.ConnectError("refused")),
])
async def test_the_key_never_reaches_a_log_on_a_failing_run(api, state, sent, warnings, activity, integration, caplog,
                                                            where, answer):
    caplog.set_level(logging.DEBUG)
    api.add_vehicle(101)
    api.fail(where, answer)
    await read_up_to(state, integration, 101)
    with pytest.raises(IntegrationError):
        await pull(integration)
    logged = everything_logged(caplog, warnings, activity, state)
    assert not any(form in logged for form in TOKEN_FORMS)


def test_a_request_line_with_a_query_string_is_logged_without_it():
    record = logging.LogRecord("httpx", logging.INFO, __file__, 1, 'HTTP Request: %s %s "%s"',
                               ("GET", httpx.URL(f"{BASE_URL}Vehicles/All?api_token=SECRET"), "HTTP/1.1 200 OK"),
                               None)
    assert handlers.DropQueryStrings().filter(record)
    assert "SECRET" not in record.getMessage() and "/Vehicles/All" in record.getMessage()


def test_a_record_that_still_holds_a_query_isnt_logged():
    record = logging.LogRecord("httpx", logging.INFO, __file__, 1, "GET https://x.test/a?api_token=SECRET", (), None)
    assert not handlers.DropQueryStrings().filter(record)


@pytest.mark.parametrize("name", ["httpx", "httpcore", "httpcore.connection", "httpcore.http11"])
def test_httpx_and_httpcores_own_loggers_drop_a_query_string(name, caplog):
    caplog.set_level(logging.DEBUG)
    logging.getLogger(name).debug("send_request_headers.started request=<Request [b'GET', %s]>",
                                  f"{BASE_URL}Vehicles/All?api_token=SECRET")
    assert "SECRET" not in caplog.text


# Mireo's rate limit (Level 1: a burst of 17 requests got 429; the probe's 16 requests 1 s apart didn't)

@pytest.mark.asyncio
async def test_requests_to_mireo_are_at_least_a_second_apart_retries_included(api, state, sent, integration):
    for vehicle_id in (101, 102, 103):
        api.add_vehicle(vehicle_id)
    api.fail(102, 503)  # two tries
    await read_up_to(state, integration, 101, 102, 103)
    await pull(integration)
    assert len(api.requests) == 5  # the list, 101, 102 twice, 103
    assert api.sleeps == [handlers.REQUEST_SPACING_SECONDS] * 4  # the fake clock stands still between requests
    assert handlers.VEHICLE_CONCURRENCY == 1


@pytest.mark.asyncio
async def test_one_rate_limit_mid_run_waits_and_tries_again_without_a_pause(api, state, sent, integration):
    for vehicle_id in (101, 102, 103):
        api.add_vehicle(vehicle_id)
        api.add_position(vehicle_id, NOW_S - 5 * MINUTE)
    api.fail(102, 429, None)
    await read_up_to(state, integration, 101, 102, 103)

    result = await pull(integration)

    assert handlers.RATE_LIMIT_WAIT_SECONDS in api.sleeps
    assert sorted({o["source"] for o in observations(sent)}) == ["101", "102", "103"]
    assert result["vehicles_skipped"] == 0 and state.get(integration, handlers.PAUSE_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_second_rate_limit_pauses_the_connection_and_keeps_what_was_sent(api, state, sent, integration):
    for vehicle_id in (101, 102):
        api.add_vehicle(vehicle_id)
        api.add_position(vehicle_id, NOW_S - 5 * MINUTE)
    api.fail(102, 429)
    await read_up_to(state, integration, 101, 102)
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)
    assert sent_times(sent, "101") == [iso(NOW_S - 5 * MINUTE)]
    assert state.vehicle(integration, 101)["read_to"] == NOW_S
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)["until"] == NOW_S + handlers.PAUSE_SECONDS


@pytest.mark.asyncio
async def test_a_rate_limit_too_close_to_the_deadline_doesnt_wait(api):
    api.add_vehicle(101)
    api.fail("Vehicles/All", 429, None)
    mireo = handlers._Api(handlers.Credentials(BASE_URL, SecretStr(TOKEN)),
                          deadline=api.clock + handlers.RATE_LIMIT_WAIT_SECONDS - 1)
    with pytest.raises(handlers.MireoRateLimited):
        await mireo.list_vehicles()
    assert handlers.RATE_LIMIT_WAIT_SECONDS not in api.sleeps


@pytest.mark.asyncio
async def test_a_second_rate_limit_on_another_vehicle_pauses_rather_than_waiting_again(api, state, sent, integration):
    for vehicle_id in (101, 102, 103):
        api.add_vehicle(vehicle_id)
        api.add_position(vehicle_id, NOW_S - 5 * MINUTE)
    api.fail(101, 429, None)
    api.fail(103, 429, None)  # would pass after a wait: the run doesn't wait twice
    await read_up_to(state, integration, 101, 102, 103)
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)
    assert api.sleeps.count(handlers.RATE_LIMIT_WAIT_SECONDS) == 1
    assert sorted({o["source"] for o in observations(sent)}) == ["101", "102"]
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is not None


# Final review (2026-12-16)

@pytest.mark.asyncio
async def test_a_gundi_login_failure_ends_the_run_and_isnt_taken_for_a_refusal(api, state, sent, integration):
    api.add_vehicle(101)
    for minutes in (8, 6, 4):
        api.add_position(101, NOW_S - minutes * MINUTE)
    await read_up_to(state, integration, 101)
    before = state.vehicle(integration, 101)
    sent.side_effect = AuthenticationError("invalid_grant", status_code=400)

    with pytest.raises(AuthenticationError):
        await pull(integration)

    assert sent.call_count == 1  # not split as if Gundi refused the positions
    assert state.vehicle(integration, 101) == before


@pytest.mark.asyncio
async def test_a_lone_position_gundi_refuses_first_in_the_run_is_retried_after_the_others_and_skipped(
        api, state, sent, integration):
    api.add_vehicle(101)  # first in the list: nothing is sent yet when its one new position is refused
    api.add_vehicle(102)
    api.add_position(101, NOW_S - 5 * MINUTE)
    api.add_position(102, NOW_S - 4 * MINUTE)
    await read_up_to(state, integration, 101, 102)
    bad = iso(NOW_S - 5 * MINUTE)

    async def refuse_the_bad_one(observations, integration_id):
        if any(o["recorded_at"] == bad for o in observations):
            raise gundi_error(422)
        return {}
    sent.side_effect = refuse_the_bad_one

    result = await pull(integration)

    assert [v for v, _, _ in reads(api)] == ["101", "102", "101"]
    assert result["observations_rejected"] == 1 and result["vehicles_skipped"] == 0
    assert state.vehicle(integration, 101)["last_position"] == NOW_S - 5 * MINUTE
    assert "failures" not in state.vehicle(integration, 101)


@pytest.mark.asyncio
async def test_a_lone_refused_position_with_nothing_else_sent_still_fails_the_vehicle_after_one_retry(
        api, state, sent, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)  # parked: nothing to send
    api.add_position(101, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 101, 102)
    sent.side_effect = gundi_error(422)

    result = await pull(integration)

    assert [v for v, _, _ in reads(api)] == ["101", "102", "101"]
    assert result["vehicles_skipped"] == 1 and state.vehicle(integration, 101)["failures"] == 1
    assert state.vehicle(integration, 101)["read_to"] == NOW_S - 10 * MINUTE  # nothing skipped


# Gundi refusing a lone position on weak evidence, and Gundi errors kept out of the Logs tab

def accept_then_refuse(accepted_calls):
    """A Gundi that accepts its first `accepted_calls` requests, then refuses every one (a mid-run fault)."""
    calls = []

    async def send(observations, integration_id):
        calls.append(observations)
        if len(calls) > accepted_calls:
            raise gundi_error(400)
        return {}
    return send


@pytest.mark.asyncio
async def test_gundi_refusing_everything_mid_run_skips_no_lone_position(api, state, sent, integration):
    """Gundi accepted an earlier vehicle, then refuses everything: the lone position is put back once, refused again
    with nothing accepted in between, and kept for the next run rather than skipped."""
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.add_position(101, NOW_S - 6 * MINUTE)
    api.add_position(102, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 101, 102)
    sent.side_effect = accept_then_refuse(1)

    result = await pull(integration)

    assert [v for v, _, _ in reads(api)] == ["101", "102", "102"]
    assert result["observations_rejected"] == 0 and result["vehicles_skipped"] == 1
    assert state.vehicle(integration, 102)["read_to"] == NOW_S - 10 * MINUTE  # read again next run
    sent.side_effect = None  # Gundi is back
    api.clock += 10 * MINUTE
    api.now += 10 * MINUTE
    await pull(integration)
    assert iso(NOW_S - 5 * MINUTE) in sent_times(sent, "102")


@pytest.mark.asyncio
async def test_a_skipped_refused_position_is_warned_about_once_a_day(api, state, sent, integration, warnings):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.add_position(101, NOW_S - 5 * MINUTE)
    api.add_position(102, NOW_S - 4 * MINUTE)
    await read_up_to(state, integration, 101, 102)
    bad = iso(NOW_S - 5 * MINUTE)

    async def refuse_the_bad_one(observations, integration_id):
        if any(o["recorded_at"] == bad for o in observations):
            raise gundi_error(422)
        return {}
    sent.side_effect = refuse_the_bad_one

    result = await pull(integration)

    assert result["observations_rejected"] == 1
    assert titles(warnings) == [
        "Gundi refused 1 position; they were skipped, and the rest of each vehicle's positions were sent"]
    data = warnings.call_args.kwargs["data"]
    assert data["refused_by_gundi"] == 1 and list(data["refused_by_vehicle"].values()) == [1]


@pytest.mark.asyncio
async def test_a_vehicle_gundi_refuses_is_reported_with_the_status_only(api, state, sent, integration, warnings):
    """Gundi's answer may quote the observations (coordinates, fields): only its status reaches the Logs tab. The
    vehicle's name is listed, as for any failed vehicle."""
    api.add_vehicle(101, registration_number="ZG101", name="Patrol 9")
    for minutes in (8, 6, 4):
        api.add_position(101, NOW_S - minutes * MINUTE)
    api.add_vehicle(102)
    api.add_position(102, NOW_S - 3 * MINUTE)
    await read_up_to(state, integration, 101, 102)

    async def refuse_101(observations, integration_id):
        if any(o["source"] == "101" for o in observations):
            raise GundiAPIError(422, "bad observation QUOTED-DATA at 45.81, 15.98")
        return {}
    sent.side_effect = refuse_101

    await pull(integration)

    assert state.vehicle(integration, 101)["last_error"] == "Gundi refused the vehicle's positions (HTTP 422)"
    assert "QUOTED-DATA" not in str(warnings.call_args_list) and "45.81" not in str(warnings.call_args_list)


def gundi_failure_with_request(kind, secret):
    """How gundi-client-v2 fails a send: a GundiAPIError chained from httpx's error, or a timeout, both holding the
    request (the observations)."""
    request = httpx.Request("POST", "https://gundi.example.test/v2/observations/",
                            json=[{"source_name": secret, "location": {"lat": 45.81, "lon": 15.98}}])
    if kind == "timeout":
        return httpx.ReadTimeout("timed out", request=request)
    response = httpx.Response(503, request=request, text=f'{{"detail": "unavailable for {secret}"}}')
    try:
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as cause:
            raise GundiAPIError(503, response.text) from cause
    except GundiAPIError as error:
        return error


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["status", "timeout"])
async def test_a_failed_send_puts_no_observation_data_in_the_failure_event(api, state, sent, integration, mocker,
                                                                         kind):
    from app.services import action_runner
    secret = "ZG-SECRET - Patrol 9"
    api.add_vehicle(101, registration_number="ZG-SECRET", name="Patrol 9")
    api.add_position(101, NOW_S - 5 * MINUTE)
    await read_up_to(state, integration, 101)
    sent.side_effect = gundi_failure_with_request(kind, secret)
    publish = mocker.patch.object(action_runner, "publish_event", AsyncMock())
    with pytest.raises(Exception) as raised:
        await pull(integration)
    error = raised.value
    assert is_retryable_failure(error)  # a 503 or a timeout is still retried
    try:
        raise error
    except Exception as e:
        response = await action_runner._handle_error(e, str(integration.id), "pull_observations")
    published = str([call.kwargs or call.args for call in publish.call_args_list])
    for text in (response.body.decode(), published, str(error)):
        assert "ZG-SECRET" not in text and "45.81" not in text



@pytest.mark.asyncio
async def test_an_error_while_splitting_a_refused_batch_doesnt_carry_gundis_refusal(api, state, sent, integration,
                                                                                    mocker):
    """From Python 3.12 asyncio.wait_for no longer runs the send in a task of its own; without one, an error in a half
    would carry the refusal (whose text may quote the observations) as its context if the split ran in the except."""
    async def await_directly(coroutine, timeout):
        return await coroutine
    mocker.patch.object(handlers.asyncio, "wait_for", await_directly)
    api.add_vehicle(101)
    for minutes in (8, 6, 4):
        api.add_position(101, NOW_S - minutes * MINUTE)
    await read_up_to(state, integration, 101)
    sent.side_effect = [GundiAPIError(400, "bad observation QUOTED-DATA"),
                        AuthenticationError("invalid_grant", status_code=400)]
    with pytest.raises(AuthenticationError) as raised:
        await pull(integration)
    chain, error = [], raised.value
    while error is not None:
        chain.append(error)
        error = error.__cause__ or error.__context__
    assert not any("QUOTED-DATA" in str(link) for link in chain)


def test_only_errors_that_can_hold_the_request_are_rebuilt():
    unexpected = KeyError("bug")
    assert handlers._without_observations(unexpected) is unexpected  # its traceback is kept
    request = httpx.Request("POST", "https://gundi.example.test/v2/observations/", json=[{"x": "QUOTED-DATA"}])
    timeout = handlers._without_observations(httpx.ReadTimeout("timed out", request=request))
    assert type(timeout) is httpx.ReadTimeout and is_retryable_failure(timeout)
    with pytest.raises(RuntimeError):
        _ = timeout.request  # no request left for the runner to attach


@pytest.mark.asyncio
async def test_a_different_lone_position_refused_on_the_retry_is_not_taken_for_the_first_ones_second_refusal(
        api, state, sent, integration):
    """The vehicle uploads 200 positions between its lone refusal and its retry: the retry sends a full batch (the first
    refused position included, now accepted) and then a different lone position. Gundi refusing that one is its first
    refusal, so it is kept for the next run, not skipped."""
    api.add_vehicle(101)
    api.add_vehicle(102)
    first = NOW_S - 570
    api.add_position(101, first)
    api.add_position(102, NOW_S - 4 * MINUTE)
    await read_up_to(state, integration, 101, 102)
    newest = NOW_S - 500 + 2 * 199
    calls = []

    async def gundi(observations, integration_id):
        calls.append(observations)
        times = [o["recorded_at"] for o in observations]
        if len(calls) == 1 and times == [iso(first)]:
            for i in range(200):  # a late upload lands before the retry
                api.add_position(101, NOW_S - 500 + 2 * i)
            raise gundi_error(422)
        if times == [iso(newest)]:
            raise gundi_error(422)  # a refusal that may pass
        return {}
    sent.side_effect = gundi

    result = await pull(integration)

    assert result["observations_rejected"] == 0
    assert state.vehicle(integration, 101)["last_position"] < newest  # not skipped: sent again next run
