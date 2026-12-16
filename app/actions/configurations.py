from pydantic import Field, SecretStr, validator

from app.services.utils import GlobalUISchemaOptions

from .core import AuthActionConfiguration, ExecutableActionMixin, PullActionConfiguration

# How far back a vehicle's positions are read the first time it is seen, as Gundi v1's initial_data_window_days.
DEFAULT_LOOKBACK_DAYS = 3

# Mireo's Fleet web API (decided 2026-12-16, plan.md section 0). The portal shows no base URL for this type
# (gundi-portal's TYPES_WITH_REQUIRED_BASE_URL), so the address is set here, with the key, as Wells Fargo does.
DEFAULT_ENDPOINT = "https://fleet.mireo.hr/Fleet2009/webAPIServer/"


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    endpoint: str = Field(
        DEFAULT_ENDPOINT,
        title="Connection URL",
        description=(
            f"The Mireo Fleet API address. Leave it as {DEFAULT_ENDPOINT} unless Mireo gave the account another "
            "one. It must start with https://, and must not include the API token."
        ),
        # Masked in activity events (the template's redaction reads writeOnly; the portal form is unchanged): an
        # address pasted with ?api_token=... would otherwise go out in clear with every failure event.
        writeOnly=True,
    )
    api_token: SecretStr = Field(
        ...,
        title="API token",
        description="The API token of the Mireo Fleet account the vehicles are registered to.",
        format="password",
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["endpoint", "api_token"],
    )

    @validator("endpoint", pre=True, always=True)
    def blank_endpoint_is_the_default(cls, value):
        # The portal saves a cleared field as "", and settings saved before the field existed have none. Whether
        # the address can be used is checked when it is, so the connection test can say what's wrong with it.
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_ENDPOINT
        return value.strip() if isinstance(value, str) else value

    @validator("api_token")
    def api_token_is_not_blank(cls, value: SecretStr) -> SecretStr:
        # A token pasted with a space or a newline at either end would be refused as a wrong key.
        token = value.get_secret_value().strip()
        if not token:
            raise ValueError("the API token must not be blank")
        return SecretStr(token)


# v1 got a subject type from Gundi v1's device-group settings, filled in by routing; v2 routing doesn't, so without
# one EarthRanger makes new subjects rangers. Mireo tracks vehicles (decided 2026-12-16, as the other v2 connectors).
DEFAULT_SUBJECT_TYPE = "truck"
SUBJECT_TYPE_MAX_LENGTH = 40  # EarthRanger's SubjectSubType.value; a longer one fails at EarthRanger, not in the form


class PullObservationsConfig(PullActionConfiguration):
    initial_lookback_days: int = Field(
        DEFAULT_LOOKBACK_DAYS,
        title="Days to look back on the first run",
        ge=1,
        le=7,
        description="How many days of each vehicle's positions to bring in the first time the vehicle is seen.",
    )

    subject_type: str = Field(
        DEFAULT_SUBJECT_TYPE,
        title="Subject type",
        max_length=SUBJECT_TYPE_MAX_LENGTH,
        description=(
            "The EarthRanger subject type given to vehicles seen for the first time, for example car or truck. "
            "Defaults to truck. Subjects already in EarthRanger keep their type."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "initial_lookback_days", "subject_type"],
    )

    @validator("subject_type", pre=True, always=True)
    def blank_subject_type_is_the_default(cls, value):
        # The portal saves a cleared field as "", and Gundi drops an empty subject type, which would leave
        # new subjects as EarthRanger's default (rangers) again.
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_SUBJECT_TYPE
        # EarthRanger's subtype values are lowercase slugs, and it creates a missing one on demand from the exact
        # value, so "Truck" would make new vehicles a separate, unconfigured subtype rather than trucks.
        return value.strip().lower() if isinstance(value, str) else value
