"""The pvpc_hourly_pricing integration to collect Spain official electric prices."""

from datetime import timedelta
from functools import partial
import logging
from time import monotonic
from types import SimpleNamespace

import aiohttp
from aiopvpc import (
    BadApiTokenAuthError,
    EsiosApiData,
    PVPCData,
    get_enabled_sensor_keys,
)

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_API_TOKEN, Platform
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.aiohttp_client import async_create_clientsession
import homeassistant.helpers.entity_registry as er
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import dt as dt_util

from .const import ATTR_POWER, ATTR_POWER_P3, ATTR_TARIFF, CONF_USE_API_TOKEN, DOMAIN

_LOGGER = logging.getLogger(__name__)
PLATFORMS: list[Platform] = [Platform.SENSOR]
CONFIG_SCHEMA = cv.removed(DOMAIN, raise_if_present=False)
_ESIOS_BACKOFF = f"{DOMAIN}_esios_backoff"
_INITIAL_COOLDOWN = timedelta(minutes=30).total_seconds()
_MAX_COOLDOWN = timedelta(hours=4).total_seconds()


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up pvpc hourly pricing from a config entry."""
    entity_registry = er.async_get(hass)
    entries = er.async_entries_for_config_entry(entity_registry, entry.entry_id)
    sensor_keys = get_enabled_sensor_keys(
        using_private_api=entry.data.get(CONF_USE_API_TOKEN, False),
        disabled_sensor_ids=[sensor.unique_id for sensor in entries if sensor.disabled],
    )
    coordinator = ElecPricesDataUpdateCoordinator(hass, entry, sensor_keys)
    await coordinator.async_config_entry_first_refresh()

    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = coordinator
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    entry.async_on_unload(entry.add_update_listener(async_update_options))
    return True


async def async_update_options(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Handle options update."""
    if any(
        entry.data.get(attrib) != entry.options.get(attrib)
        for attrib in (ATTR_POWER, ATTR_POWER_P3, CONF_USE_API_TOKEN, CONF_API_TOKEN)
    ):
        # update entry replacing data with new options
        hass.config_entries.async_update_entry(
            entry, data={**entry.data, **entry.options}
        )
        await hass.config_entries.async_reload(entry.entry_id)


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unload_ok:
        hass.data[DOMAIN].pop(entry.entry_id)
    return unload_ok


class _EsiosBackoff:
    """Share an ESIOS block cooldown across entries and reloads."""

    _retry_at = 0.0
    _next_delay = _INITIAL_COOLDOWN

    @property
    def active(self) -> bool:
        """Return whether requests are paused."""
        return monotonic() < self._retry_at

    def trace_config(self, *, using_private_api: bool) -> aiohttp.TraceConfig:
        """Create request hooks for an ESIOS session."""
        trace = aiohttp.TraceConfig()
        trace.on_request_start.append(self._on_request_start)
        trace.on_request_end.append(
            partial(self._on_request_end, using_private_api=using_private_api)
        )
        return trace

    async def _on_request_start(
        self,
        session: aiohttp.ClientSession,
        context: SimpleNamespace,
        params: aiohttp.TraceRequestStartParams,
    ) -> None:
        if self.active:
            raise aiohttp.ClientError("ESIOS API cooldown after HTTP 403")

    async def _on_request_end(
        self,
        session: aiohttp.ClientSession,
        context: SimpleNamespace,
        params: aiohttp.TraceRequestEndParams,
        *,
        using_private_api: bool,
    ) -> None:
        response = params.response
        if response.status == 403 and (
            not using_private_api or response.content_type == "text/html"
        ):
            now = monotonic()
            if now >= self._retry_at:
                self._retry_at = now + self._next_delay
                self._next_delay = min(2 * self._next_delay, _MAX_COOLDOWN)
            response.release()
            # aiopvpc handles ClientError as a failed download and uses cached prices.
            raise aiohttp.ClientError("ESIOS API returned HTTP 403; backing off")
        if 200 <= response.status < 300 and not self.active:
            self._next_delay = _INITIAL_COOLDOWN


def async_get_esios_session(
    hass: HomeAssistant, *, using_private_api: bool
) -> aiohttp.ClientSession:
    """Create an ESIOS session with the shared cooldown."""
    backoff = hass.data.setdefault(_ESIOS_BACKOFF, _EsiosBackoff())
    return async_create_clientsession(
        hass, trace_configs=[backoff.trace_config(using_private_api=using_private_api)]
    )


def esios_in_cooldown(hass: HomeAssistant) -> bool:
    """Return whether ESIOS requests are paused after a block."""
    backoff = hass.data.get(_ESIOS_BACKOFF)
    return backoff is not None and backoff.active


class ElecPricesDataUpdateCoordinator(DataUpdateCoordinator[EsiosApiData]):
    """Class to manage fetching Electricity prices data from API."""

    def __init__(
        self, hass: HomeAssistant, entry: ConfigEntry, sensor_keys: set[str]
    ) -> None:
        """Initialize."""
        api_token = None
        if entry.data.get(CONF_USE_API_TOKEN, False):
            api_token = entry.data.get(CONF_API_TOKEN)
        self.api = PVPCData(
            session=async_get_esios_session(
                hass, using_private_api=api_token is not None
            ),
            tariff=entry.data[ATTR_TARIFF],
            local_timezone=hass.config.time_zone,
            power=entry.data[ATTR_POWER],
            power_valley=entry.data[ATTR_POWER_P3],
            api_token=api_token,
            sensor_keys=tuple(sensor_keys),
        )
        super().__init__(
            hass, _LOGGER, name=DOMAIN, update_interval=timedelta(minutes=30)
        )
        self._entry = entry

    @property
    def entry_id(self) -> str:
        """Return entry ID."""
        return self._entry.entry_id

    async def _async_update_data(self) -> EsiosApiData:
        """Update electricity prices from the ESIOS API."""
        try:
            api_data = await self.api.async_update_all(self.data, dt_util.utcnow())
        except BadApiTokenAuthError as exc:
            raise ConfigEntryAuthFailed from exc
        if (
            not api_data
            or not api_data.sensors
            or not any(api_data.availability.values())
        ):
            raise UpdateFailed
        return api_data
