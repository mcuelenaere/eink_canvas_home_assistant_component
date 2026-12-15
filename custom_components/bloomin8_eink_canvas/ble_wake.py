"""BLE wake helper for BLOOMIN8 E-Ink Canvas.

Centralizes the wake logic used by:
- API client auto/forced wake
- Wake (Bluetooth) button
- Config flow pre-wake during setup/reconfigure

Home Assistant specifics:
- Uses HA Bluetooth cache to resolve BLEDevice (local adapter and/or proxies).
- Must be async and must not block the event loop.
- Must be tolerant: BLE can be flaky; failures should be best-effort.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass

from homeassistant.components import bluetooth
from homeassistant.core import HomeAssistant

from .const import (
    BLE_CHAR_UUID,
    BLE_CMD_CHAR_UUID,
    BLE_CMD_GET_INFO,
    BLE_GET_INFO_INTERVAL_SECONDS,
    BLE_NOTIFY_CHAR_UUID,
    BLE_WAKE_PAYLOAD_OFF,
    BLE_WAKE_PAYLOAD_ON,
    BLE_WAKE_POST_PULSE_HOLD_SECONDS,
    BLE_WAKE_PULSE_GAP_SECONDS,
    BLE_WAKE_WIFI_TIMEOUT_SECONDS,
)

_LOGGER = logging.getLogger(__name__)


@dataclass(slots=True)
class BleWakeResult:
    attempted: bool
    ok: bool
    mode: str
    connect_dt: float | None = None
    write_dt: float | None = None
    release_dt: float | None = None
    disconnect_dt: float | None = None
    disconnect_timed_out: bool = False
    used_char: str | None = None
    used_write_response: bool | None = None
    release_ok: bool | None = None
    # Only set on firmware with the FFF0 JSON channel (1.8.x):
    booted: bool | None = None  # saw {"msg":"System booted"}
    wifi_up: bool | None = None  # saw greet with "sta":2
    wifi_ip: str | None = None  # "sip" from that greet
    wifi_dt: float | None = None  # pulse -> "sta":2
    error: str | None = None


async def _async_wake_session(client, result: BleWakeResult, log_prefix: str, mac: str) -> None:
    """Wake the frame the way the official app does, filling in `result`.

    HCI snoop of the app (fw 1.8.46): subscribe FFF1 -> 0x01, 0x00 to F001
    (Write Command, ~6-9ms apart) -> poll {"cmd":"getInfo"} on FFF2 every
    ~500ms -> stay connected until a greet with "sta":2 (Wi-Fi up), ~3-4s.
    We used to disconnect ~20-70ms after the pulse, and the frame often stayed
    asleep. Firmware without FFF1/FFF2 (0.3.x) gets the pulse plus a short hold.
    """
    try:
        services = client.services
        has_uart = (
            services.get_characteristic(BLE_NOTIFY_CHAR_UUID) is not None
            and services.get_characteristic(BLE_CMD_CHAR_UUID) is not None
        )
    except Exception:  # noqa: BLE001 - services not resolved; plain pulse
        has_uart = False

    wifi_up = asyncio.Event()
    buf = bytearray()
    t_pulse = 0.0

    def _on_notify(_sender, data: bytearray) -> None:
        # Messages are JSON lines terminated by \r\n; a small MTU may split them.
        # Never log raw messages: greets contain the device token.
        buf.extend(data)
        while b"\n" in buf:
            line, _, rest = bytes(buf).partition(b"\n")
            buf[:] = rest
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            if not isinstance(msg, dict):
                continue
            if msg.get("msg") == "System booted":
                result.booted = True
            info = msg.get("data")
            # The first "sta":2 greet can still say "connecting" without an IP;
            # only treat Wi-Fi as up once "sip" is present (~0.4s later).
            if isinstance(info, dict) and info.get("sta") == 2 and info.get("sip") and not wifi_up.is_set():
                result.wifi_ip = info.get("sip")
                result.wifi_dt = time.monotonic() - t_pulse
                wifi_up.set()

    if has_uart:
        try:
            await asyncio.wait_for(client.start_notify(BLE_NOTIFY_CHAR_UUID, _on_notify), timeout=5)
        except Exception as err:  # noqa: BLE001 - degrade to plain pulse
            has_uart = False
            _LOGGER.debug(
                "%s: subscribing to status notifications failed (mac=%s, err=%s: %s)",
                log_prefix,
                mac,
                type(err).__name__,
                err,
            )

    # Firmware only declares Write Command (no response); see 5e6a92a.
    result.used_char = BLE_CHAR_UUID
    result.used_write_response = False
    t_pulse = time.monotonic()
    await client.write_gatt_char(BLE_CHAR_UUID, BLE_WAKE_PAYLOAD_ON, response=False)
    result.write_dt = time.monotonic() - t_pulse

    result.release_ok = False
    try:
        await asyncio.sleep(BLE_WAKE_PULSE_GAP_SECONDS)
        t = time.monotonic()
        await client.write_gatt_char(BLE_CHAR_UUID, BLE_WAKE_PAYLOAD_OFF, response=False)
        result.release_dt = time.monotonic() - t
        result.release_ok = True
    except Exception as err:  # noqa: BLE001 - best-effort
        _LOGGER.debug(
            "%s release write failed (mac=%s, err=%s: %s)", log_prefix, mac, type(err).__name__, err
        )

    if not has_uart:
        await asyncio.sleep(BLE_WAKE_POST_PULSE_HOLD_SECONDS)
        return

    # Keep the link up and poll, like the app, until Wi-Fi is up or we time out.
    deadline = time.monotonic() + BLE_WAKE_WIFI_TIMEOUT_SECONDS
    while not wifi_up.is_set() and time.monotonic() < deadline:
        try:
            await client.write_gatt_char(BLE_CMD_CHAR_UUID, BLE_CMD_GET_INFO, response=False)
        except Exception as err:  # noqa: BLE001 - keep waiting for notifies anyway
            _LOGGER.debug("%s getInfo write failed (mac=%s, err=%s: %s)", log_prefix, mac, type(err).__name__, err)
        try:
            await asyncio.wait_for(wifi_up.wait(), timeout=BLE_GET_INFO_INTERVAL_SECONDS)
        except asyncio.TimeoutError:
            pass
    result.booted = bool(result.booted)
    result.wifi_up = wifi_up.is_set()


async def async_ble_wake(
    hass: HomeAssistant,
    mac_address: str,
    *,
    log_prefix: str = "BLE wake",
    connect_timeout: float = 6,
    max_attempts: int = 2,
    disconnect_timeout: float = 5,
) -> BleWakeResult:
    """Best-effort: wake the device via BLE.

    On 1.8.x firmware this returns once the frame reports Wi-Fi up (or after
    BLE_WAKE_WIFI_TIMEOUT_SECONDS); see `_async_wake_session`.
    """

    mac = (mac_address or "").strip()
    if not mac:
        return BleWakeResult(attempted=False, ok=False, mode="none", error="missing mac")

    ble_device = bluetooth.async_ble_device_from_address(hass, mac, connectable=True)
    if not ble_device:
        return BleWakeResult(
            attempted=False,
            ok=False,
            mode="none",
            error="not found in HA Bluetooth cache or not connectable",
        )

    # Import bleak lazily.
    try:
        from bleak import BleakClient  # type: ignore
    except ImportError:
        _LOGGER.warning("%s enabled but 'bleak' is not available; skipping", log_prefix)
        return BleWakeResult(attempted=False, ok=False, mode="none", error="bleak not available")

    # Prefer HA-recommended connector when available.
    try:
        from bleak_retry_connector import (  # type: ignore
            BleakClientWithServiceCache,
            establish_connection,
        )
    except ImportError:
        establish_connection = None

    result = BleWakeResult(
        attempted=True,
        ok=False,
        mode="bleak_retry_connector" if establish_connection else "bleak",
    )
    client = None
    try:
        t_connect_start = time.monotonic()
        if establish_connection is not None:
            client = await asyncio.wait_for(
                establish_connection(
                    BleakClientWithServiceCache,
                    ble_device,
                    name=getattr(ble_device, "name", None) or mac,
                    max_attempts=int(max_attempts),
                ),
                timeout=float(connect_timeout),
            )
        else:
            client = BleakClient(ble_device)
            await asyncio.wait_for(client.connect(), timeout=float(connect_timeout))
        result.connect_dt = time.monotonic() - t_connect_start

        await _async_wake_session(client, result, log_prefix, mac)
        result.ok = True
    except Exception as err:  # noqa: BLE001 - best-effort
        result.error = f"{type(err).__name__}: {err}"
    finally:
        if client is not None:
            t_disconnect_start = time.monotonic()
            try:
                await asyncio.wait_for(client.disconnect(), timeout=float(disconnect_timeout))
            except asyncio.TimeoutError:
                result.disconnect_timed_out = True
            except Exception:  # noqa: BLE001 - best-effort
                pass
            result.disconnect_dt = time.monotonic() - t_disconnect_start
    return result
