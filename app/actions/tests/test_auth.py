"""Tests for the Mireo settings models and the Authentication action (the portal's connection test)."""
import uuid
from types import SimpleNamespace

import httpx
import pydantic
import pytest
import respx

from app.actions import handlers
from app.actions.configurations import AuthenticateConfig, PullObservationsConfig
from app.actions.tests.fake_mireo import BASE_URL, HOST, TOKEN, FakeMireo, text
from app.services.errors import (
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationRateLimitError,
)
from app.services.retry_policies import is_retryable_failure

AUTH = {"api_token": TOKEN}


def make_integration(endpoint=BASE_URL, auth_data=AUTH):
    configurations = []
    if auth_data is not None:
        data = dict(auth_data)
        if endpoint is not None and "endpoint" not in data:
            data["endpoint"] = endpoint
        configurations.append(SimpleNamespace(action=SimpleNamespace(value="auth"), data=data))
    return SimpleNamespace(id=uuid.uuid4(), base_url="https://ignored.example.test/", configurations=configurations)


@pytest.fixture
def api():
    fake = FakeMireo()
    fake.add_vehicle(101)
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


async def check(endpoint=BASE_URL, token=TOKEN):
    config = AuthenticateConfig.parse_obj({"api_token": token, "endpoint": endpoint})
    return await handlers.action_auth(integration=make_integration(endpoint), action_config=config)


# Settings models

def test_the_api_token_is_a_masked_secret():
    config = AuthenticateConfig.parse_obj(AUTH)
    assert isinstance(config.api_token, pydantic.SecretStr)
    assert TOKEN not in repr(config) and TOKEN not in str(config.dict())
    assert AuthenticateConfig.schema()["properties"]["api_token"]["format"] == "password"


def test_the_connection_url_is_write_only_so_the_activity_log_masks_it():
    assert AuthenticateConfig.schema()["properties"]["endpoint"]["writeOnly"] is True


@pytest.mark.parametrize("data", [{"api_token": ""}, {"api_token": " \n "}, {}])
def test_a_blank_or_missing_token_is_invalid(data):
    with pytest.raises(pydantic.ValidationError):
        AuthenticateConfig.parse_obj(data)


def test_a_token_pasted_with_spaces_is_trimmed():
    assert AuthenticateConfig.parse_obj({"api_token": f" {TOKEN}\n"}).api_token.get_secret_value() == TOKEN


@pytest.mark.parametrize("data", [AUTH, {**AUTH, "endpoint": None}, {**AUTH, "endpoint": ""},
                                  {**AUTH, "endpoint": "   "}])
def test_the_connection_url_defaults_to_mireos_server(data):
    assert AuthenticateConfig.parse_obj(data).endpoint == "https://fleet.mireo.hr/Fleet2009/webAPIServer/"


@pytest.mark.parametrize("value, expected", [(None, "truck"), ("", "truck"), ("  ", "truck"), (" Car ", "car")])
def test_the_subject_type_defaults_to_truck_and_is_a_lowercase_slug(value, expected):
    assert PullObservationsConfig(subject_type=value).subject_type == expected


def test_the_pull_settings_default_to_v1s_three_days_and_truck():
    config = PullObservationsConfig()
    assert (config.initial_lookback_days, config.subject_type) == (3, "truck")


@pytest.mark.parametrize("days", [0, 8])
def test_the_lookback_is_one_to_seven_days(days):
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(initial_lookback_days=days)


def test_the_subject_type_is_at_most_40_characters():
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(subject_type="x" * 41)


# The Connection URL

@pytest.mark.parametrize("url", [
    f"{BASE_URL}?api_token={TOKEN}",  # a pasted URL holding the key
    f"{BASE_URL}#x",
    "https://user:pw@fleet.mireo.example.test/Fleet2009/webAPIServer/",
    "https://:p#w@fleet.mireo.example.test/",
    "http://fleet.mireo.example.test/Fleet2009/webAPIServer/",  # the key would travel in clear
    "fleet.mireo.example.test/Fleet2009/webAPIServer/",
    "https://fleet.mireo.example.test:abc/",
    "https://fleet mireo.example.test/",
])
def test_a_connection_url_that_could_leak_the_key_or_cant_be_used_is_refused_without_repeating_it(url):
    with pytest.raises(IntegrationConfigurationError) as raised:
        handlers._base_url(url)
    assert "Connection URL" in raised.value.message
    message = raised.value.message
    assert TOKEN not in message and "user:pw" not in message and url not in message


def test_the_mireo_server_and_another_https_root_are_accepted():
    assert handlers._base_url(None) == "https://fleet.mireo.hr/Fleet2009/webAPIServer/"
    assert handlers._base_url("https://fleet.other.example/Fleet2009/webAPIServer") == \
        "https://fleet.other.example/Fleet2009/webAPIServer"


def test_saved_settings_that_dont_parse_name_the_fields_only():
    integration = make_integration(auth_data={"api_token": "", "endpoint": BASE_URL})
    with pytest.raises(IntegrationConfigurationError) as raised:
        handlers._get_credentials(integration)
    assert "api_token" in raised.value.message


def test_credentials_never_show_the_key():
    credentials = handlers._get_credentials(make_integration())
    assert TOKEN not in repr(credentials) and TOKEN not in str(credentials)


# The connection test

@pytest.mark.asyncio
async def test_a_working_key_is_valid(api):
    assert await check() == {"valid_credentials": True, "vehicles": 1}


@pytest.mark.asyncio
async def test_a_wrong_key_is_invalid_credentials_not_an_exception(api):
    result = await check(token="wrong-key")
    assert result["valid_credentials"] is False and "API token" in result["error"]


@pytest.mark.asyncio
async def test_a_url_holding_the_key_is_invalid_without_a_request(api):
    result = await check(endpoint=f"{BASE_URL}?api_token={TOKEN}")
    assert result["valid_credentials"] is False and TOKEN not in result["error"]
    assert not api.requests


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, error, redelivered", [
    (httpx.ConnectError("refused"), IntegrationConnectionError, True),
    (503, IntegrationBadResponseError, True),
    (429, IntegrationRateLimitError, True),
    (text(200, "<html>maintenance</html>"), IntegrationBadResponseError, False),
    (404, IntegrationBadResponseError, False),
])
async def test_when_mireo_cant_say_the_test_fails_rather_than_call_the_key_invalid(api, answer, error, redelivered):
    api.fail("Vehicles/All", answer)
    with pytest.raises(error) as raised:
        await check()
    assert is_retryable_failure(raised.value) is redelivered
    assert TOKEN not in str(raised.value)
