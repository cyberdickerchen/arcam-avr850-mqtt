#!/usr/bin/env python3
"""
Arcam AVR850 to MQTT bridge, with Home Assistant discovery.

Keeps one TCP connection to the receiver (port 50000), publishes its state to
MQTT as it changes, and accepts commands over MQTT.

Usage:
    arcam_avr850_mqtt.py --config config.yaml

Settings can also come from the environment, which overrides the file:
    ARCAM_HOST, ARCAM_PORT, MQTT_HOST, MQTT_PORT, MQTT_USER, MQTT_PASS,
    MQTT_TOPIC_PREFIX, RECONNECT_INTERVAL, HEARTBEAT_INTERVAL

The protocol is described in Arcam's document SH274E for the AVR390, AVR550,
AVR850, AV860 and SR250.
"""

import argparse
import asyncio
import json
import logging
import math
import os
import signal
import sys
import time
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, Callable, Optional

try:
    import yaml
    HAS_YAML = True
except ImportError:
    HAS_YAML = False

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("arcam_bridge")

# ---------------------------------------------------------------------------
# Protocol constants
# ---------------------------------------------------------------------------
STX = 0x21  # Start transmission '!'
ETX = 0x0D  # End transmission

REQUEST_STATUS = 0xF0

VERSION = "0.9"

# The receiver drops commands that follow each other too closely
COMMAND_GAP = 0.2
# After power on it needs a moment before it answers everything
POWER_ON_DELAY = 5
# A packet that is still incomplete after this long wasn't one
PARTIAL_TIMEOUT = 1.0
SEND_TIMEOUT = 5
# Waiting commands: older ones and more than this are dropped, because nobody
# expects them any more
COMMAND_MAX_AGE = 5
COMMAND_MAX_QUEUED = 20
COMMAND_MAX_SIZE = 256

# Answer codes
class AnswerCode(IntEnum):
    STATUS_UPDATE = 0x00
    ZONE_INVALID = 0x82
    COMMAND_NOT_RECOGNISED = 0x83
    PARAMETER_NOT_RECOGNISED = 0x84
    COMMAND_INVALID_NOW = 0x85
    INVALID_DATA_LENGTH = 0x86


ANSWER_CODES = frozenset(AnswerCode)


class CommandCode(IntEnum):
    POWER = 0x00
    DISPLAY_BRIGHTNESS = 0x01
    HEADPHONES = 0x02
    SIMULATE_RC5 = 0x08
    VOLUME = 0x0D
    MUTE = 0x0E
    DIRECT_MODE = 0x0F
    DECODE_MODE_2CH = 0x10
    DECODE_MODE_MCH = 0x11
    VIDEO_OUTPUT_RES = 0x13
    MENU_STATUS = 0x14
    NETWORK_PLAYBACK = 0x1C
    CURRENT_SOURCE = 0x1D
    HEARTBEAT = 0x25
    TREBLE = 0x35
    BASS = 0x36
    ROOM_EQ = 0x37
    DOLBY_VOLUME = 0x38
    DOLBY_LEVELLER = 0x39
    DOLBY_VOLUME_CAL_OFFSET = 0x3A
    BALANCE = 0x3B
    SUB_TRIM = 0x3F
    LIPSYNC_DELAY = 0x40
    COMPRESSION = 0x41
    INCOMING_AUDIO_FORMAT = 0x43
    INCOMING_AUDIO_SAMPLE_RATE = 0x44
    VIDEO_OUTPUT_SWITCHING = 0x4F


# Lookup tables for human-readable values
SOURCE_MAP = {
    0x00: "Follow Zone 1", 0x01: "CD", 0x02: "BD", 0x03: "AV",
    0x04: "SAT", 0x05: "PVR", 0x06: "VCR", 0x08: "AUX",
    0x09: "DISPLAY", 0x0B: "FM", 0x0C: "DAB", 0x0E: "NET",
    0x0F: "USB", 0x10: "STB", 0x11: "GAME",
}

DECODE_2CH_MAP = {
    0x01: "Stereo", 0x04: "Dolby Surround", 0x07: "Neo:6 Cinema",
    0x08: "Neo:6 Music", 0x09: "5/7 Ch Stereo", 0x0A: "DTS Neural:X",
    0x0C: "DTS Virtual:X",
}

DECODE_MCH_MAP = {
    0x01: "Stereo Downmix", 0x02: "Multi-channel",
    0x03: "DTS-ES / Neural:X", 0x06: "Dolby Surround",
    0x0C: "DTS Virtual:X",
}

AUDIO_FORMAT_MAP = {
    0x00: "PCM", 0x01: "Analogue Direct", 0x02: "Dolby Digital",
    0x03: "Dolby Digital EX", 0x04: "Dolby Digital Surround",
    0x05: "Dolby Digital Plus", 0x06: "Dolby TrueHD",
    0x07: "DTS", 0x08: "DTS 96/24", 0x09: "DTS ES Matrix",
    0x0A: "DTS ES Discrete", 0x0B: "DTS ES Matrix 96/24",
    0x0C: "DTS ES Discrete 96/24", 0x0D: "DTS HD Master Audio",
    0x0E: "DTS HD High Res", 0x0F: "DTS Low Bit Rate",
    0x10: "DTS Core", 0x13: "PCM Zero", 0x14: "Unsupported",
    0x15: "Undetected", 0x16: "Dolby Atmos", 0x17: "DTS:X",
    0x18: "IMAX Enhanced",
}

SAMPLE_RATE_MAP = {
    0x00: "32 kHz", 0x01: "44.1 kHz", 0x02: "48 kHz",
    0x03: "88.2 kHz", 0x04: "96 kHz", 0x05: "176.4 kHz",
    0x06: "192 kHz", 0x07: "Unknown", 0x08: "Undetected",
}

COMPRESSION_MAP = {0x00: "Off", 0x01: "Medium", 0x02: "High"}

BRIGHTNESS_MAP = {0x00: "Off", 0x01: "L1", 0x02: "L2"}

VIDEO_RES_MAP = {
    0x02: "SD Progressive", 0x03: "720p", 0x04: "1080i",
    0x05: "1080p", 0x06: "Preferred", 0x07: "Bypass", 0x08: "4K",
}

HDMI_OUTPUT_MAP = {0x02: "HDMI 1", 0x03: "HDMI 2", 0x04: "HDMI 1 & 2"}

MENU_STATUS_MAP = {
    0x00: "Closed", 0x02: "Setup", 0x03: "Trim", 0x04: "Bass",
    0x05: "Treble", 0x06: "Sync", 0x07: "Sub", 0x08: "Tuner",
    0x09: "Network", 0x0A: "USB",
}

NETWORK_PLAYBACK_MAP = {
    0x00: "Navigating", 0x01: "Playing", 0x02: "Paused", 0xFF: "Not Playing",
}


# RC5 remote codes (system, command) per zone, sent through SIMULATE_RC5.
# The receiver has no direct command to set these.
RC5_POWER = {
    1: {"ON": (0x10, 0x7B), "OFF": (0x10, 0x7C)},
    2: {"ON": (0x17, 0x7B), "OFF": (0x17, 0x7C)},
}
RC5_VOLUME_STEP = {
    1: {"UP": (0x10, 0x10), "DOWN": (0x10, 0x11)},
    2: {"UP": (0x17, 0x01), "DOWN": (0x17, 0x02)},
}
RC5_MUTE = {
    1: {"ON": (0x10, 0x1A), "OFF": (0x10, 0x78)},
    2: {"ON": (0x17, 0x04), "OFF": (0x17, 0x05)},
}
RC5_SOURCE = {
    1: {
        "CD": (0x10, 0x76), "BD": (0x10, 0x62), "AV": (0x10, 0x5E),
        "SAT": (0x10, 0x1B), "PVR": (0x10, 0x60), "VCR": (0x10, 0x77),
        "AUX": (0x10, 0x63), "DISPLAY": (0x10, 0x3A), "FM": (0x10, 0x1C),
        "DAB": (0x10, 0x48), "NET": (0x10, 0x5C), "USB": (0x10, 0x5D),
        "STB": (0x10, 0x64), "GAME": (0x10, 0x61),
    },
    2: {
        "Follow Zone 1": (0x10, 0x14),
        "CD": (0x17, 0x06), "BD": (0x17, 0x07), "AV": (0x17, 0x09),
        "SAT": (0x17, 0x14), "PVR": (0x17, 0x0F), "VCR": (0x17, 0x15),
        "AUX": (0x17, 0x0D), "FM": (0x17, 0x0E), "DAB": (0x17, 0x10),
        "NET": (0x17, 0x13), "USB": (0x17, 0x12), "STB": (0x17, 0x08),
        "GAME": (0x17, 0x0B),
    },
}


_RC5 = CommandCode.SIMULATE_RC5
# Main zone settings with fixed values: command code, then its data
ZONE1_OPTIONS = {
    "direct_mode": {"ON": (_RC5, 0x10, 0x4E), "OFF": (_RC5, 0x10, 0x4F)},
    "room_eq": {"ON": (CommandCode.ROOM_EQ, 0xF1), "OFF": (CommandCode.ROOM_EQ, 0xF2)},
    "dolby_volume": {"ON": (CommandCode.DOLBY_VOLUME, 0x01),
                     "OFF": (CommandCode.DOLBY_VOLUME, 0x00)},
    "compression": {v: (CommandCode.COMPRESSION, k) for k, v in COMPRESSION_MAP.items()},
    "hdmi_output": {v: (CommandCode.VIDEO_OUTPUT_SWITCHING, k)
                    for k, v in HDMI_OUTPUT_MAP.items()},
    "display_brightness": {"Off": (_RC5, 0x10, 0x1F), "L1": (_RC5, 0x10, 0x22),
                           "L2": (_RC5, 0x10, 0x23)},
    "decode_mode_2ch": {
        "Stereo": (_RC5, 0x10, 0x6B), "Dolby Surround": (_RC5, 0x10, 0x6E),
        "Neo:6 Cinema": (_RC5, 0x10, 0x6F), "Neo:6 Music": (_RC5, 0x10, 0x70),
        "5/7 Ch Stereo": (_RC5, 0x10, 0x45), "DTS Neural:X": (_RC5, 0x10, 0x71),
        "DTS Virtual:X": (_RC5, 0x10, 0x73),
    },
    "decode_mode_mch": {
        "Stereo Downmix": (_RC5, 0x10, 0x6B), "Multi-channel": (_RC5, 0x10, 0x6A),
        "DTS-ES / Neural:X": (_RC5, 0x10, 0x71), "Dolby Surround": (_RC5, 0x10, 0x6E),
        "DTS Virtual:X": (_RC5, 0x10, 0x73),
    },
}
# Main zone settings with a range: command code, minimum, maximum, step
ZONE1_NUMBERS = {
    "dolby_leveller": (CommandCode.DOLBY_LEVELLER, 0, 10, 1),
    "dolby_cal_offset": (CommandCode.DOLBY_VOLUME_CAL_OFFSET, -15, 15, 1),
    "treble": (CommandCode.TREBLE, -12, 12, 1),
    "bass": (CommandCode.BASS, -12, 12, 1),
    "balance": (CommandCode.BALANCE, -6, 6, 1),
    "sub_trim": (CommandCode.SUB_TRIM, -10, 10, 0.5),
    "lipsync_delay": (CommandCode.LIPSYNC_DELAY, 0, 250, 5),
}


# ---------------------------------------------------------------------------
# Protocol helpers
# ---------------------------------------------------------------------------
def build_command(zone: int, cc: int, data: bytes) -> bytes:
    """Build a command packet: STX ZONE CC DL DATA... ETX"""
    return bytes([STX, zone, cc, len(data)]) + data + bytes([ETX])


def decode_signed_byte(val: int) -> int:
    """Decode Arcam's signed representation: 0x81=-1, 0x82=-2, etc."""
    if val & 0x80:
        return -(val & 0x7F)
    return val


def encode_signed_byte(val: int) -> int:
    """Encode to Arcam's signed representation."""
    if val < 0:
        return 0x80 | abs(val)
    return val


# ---------------------------------------------------------------------------
# State container
# ---------------------------------------------------------------------------
@dataclass
class ArcamState:
    """What the bridge itself needs to know about the AVR."""
    power: dict[int, Optional[bool]] = field(default_factory=lambda: {1: None, 2: None})
    volume: dict[int, Optional[int]] = field(default_factory=lambda: {1: None, 2: None})
    muted: dict[int, Optional[bool]] = field(default_factory=lambda: {1: None, 2: None})
    source: dict[int, Optional[str]] = field(default_factory=lambda: {1: None, 2: None})
    decode_mode_2ch: Optional[str] = None
    decode_mode_mch: Optional[str] = None
    hdmi_output: Optional[str] = None
    connected: bool = False


# ---------------------------------------------------------------------------
# MQTT discovery entity definitions
# ---------------------------------------------------------------------------
def ha_discovery_entities(prefix: str, device_info: dict) -> list[dict]:
    """Return a list of HA MQTT discovery config payloads."""
    base = {
        "device": device_info,
        "availability_topic": f"{prefix}/status",
        "payload_available": "online",
        "payload_not_available": "offline",
    }

    entities = []

    # Not everyone has or needs these; they can be enabled in Home Assistant
    optional = {"power_z2", "volume_z2", "mute_z2", "source_z2", "menu_status", "headphones",
                "network_playback", "network_playback_name", "video_output_res"}

    def add(component, object_id, name, extra):
        topic = f"homeassistant/{component}/arcam_avr850/{object_id}/config"
        payload = {
            **base,
            "unique_id": f"arcam_avr850_{object_id}",
            "name": name,
            "default_entity_id": f"{component}.arcam_avr850_{object_id}",
            **extra,
        }
        if object_id in optional:
            payload["enabled_by_default"] = False
        entities.append({"topic": topic, "payload": payload})

    # -- Power (Zone 1) --
    add("switch", "power_z1", "Power", {
        "state_topic": f"{prefix}/zone1/power/state",
        "command_topic": f"{prefix}/zone1/power/set",
        "payload_on": "ON", "payload_off": "OFF",
        "icon": "mdi:power",
    })

    # -- Power (Zone 2) --
    add("switch", "power_z2", "Zone 2 Power", {
        "state_topic": f"{prefix}/zone2/power/state",
        "command_topic": f"{prefix}/zone2/power/set",
        "payload_on": "ON", "payload_off": "OFF",
        "icon": "mdi:power",
    })

    # -- Volume (Zone 1) --
    add("number", "volume_z1", "Volume", {
        "state_topic": f"{prefix}/zone1/volume/state",
        "command_topic": f"{prefix}/zone1/volume/set",
        "min": 0, "max": 99, "step": 1,
        "icon": "mdi:volume-high",
    })

    # -- Volume (Zone 2) --
    add("number", "volume_z2", "Zone 2 Volume", {
        "state_topic": f"{prefix}/zone2/volume/state",
        "command_topic": f"{prefix}/zone2/volume/set",
        "min": 0, "max": 99, "step": 1,
        "icon": "mdi:volume-high",
    })

    # -- Mute (Zone 1) --
    add("switch", "mute_z1", "Mute", {
        "state_topic": f"{prefix}/zone1/mute/state",
        "command_topic": f"{prefix}/zone1/mute/set",
        "payload_on": "ON", "payload_off": "OFF",
        "icon": "mdi:volume-off",
    })

    # -- Source (Zone 1) --
    add("select", "source_z1", "Source", {
        "state_topic": f"{prefix}/zone1/source/state",
        "command_topic": f"{prefix}/zone1/source/set",
        "options": list(RC5_SOURCE[1]),
        "icon": "mdi:import",
    })

    # -- Mute and source (Zone 2) --
    add("switch", "mute_z2", "Zone 2 Mute", {
        "state_topic": f"{prefix}/zone2/mute/state",
        "command_topic": f"{prefix}/zone2/mute/set",
        "payload_on": "ON", "payload_off": "OFF",
        "icon": "mdi:volume-off",
    })
    add("select", "source_z2", "Zone 2 Source", {
        "state_topic": f"{prefix}/zone2/source/state",
        "command_topic": f"{prefix}/zone2/source/set",
        "options": list(SOURCE_MAP.values()),
        "icon": "mdi:import",
    })

    # -- Direct Mode --
    add("switch", "direct_mode", "Direct Mode", {
        "state_topic": f"{prefix}/zone1/direct_mode/state",
        "command_topic": f"{prefix}/zone1/direct_mode/set",
        "payload_on": "ON", "payload_off": "OFF",
        "icon": "mdi:surround-sound",
    })

    # -- Room EQ --
    add("switch", "room_eq", "Room EQ (Dirac)", {
        "state_topic": f"{prefix}/zone1/room_eq/state",
        "command_topic": f"{prefix}/zone1/room_eq/set",
        "payload_on": "ON", "payload_off": "OFF",
        "icon": "mdi:equalizer",
    })

    # -- Dolby Volume --
    add("switch", "dolby_volume", "Dolby Volume", {
        "state_topic": f"{prefix}/zone1/dolby_volume/state",
        "command_topic": f"{prefix}/zone1/dolby_volume/set",
        "payload_on": "ON", "payload_off": "OFF",
        "icon": "mdi:dolby",
    })

    # -- Dolby Leveller --
    add("number", "dolby_leveller", "Dolby Leveller", {
        "state_topic": f"{prefix}/zone1/dolby_leveller/state",
        "command_topic": f"{prefix}/zone1/dolby_leveller/set",
        "min": 0, "max": 10, "step": 1,
        "icon": "mdi:dolby",
    })

    # -- Dolby Volume Calibration Offset --
    add("number", "dolby_cal_offset", "Dolby Volume Cal Offset", {
        "unit_of_measurement": "dB",
        "state_topic": f"{prefix}/zone1/dolby_cal_offset/state",
        "command_topic": f"{prefix}/zone1/dolby_cal_offset/set",
        "min": -15, "max": 15, "step": 1,
        "icon": "mdi:tune-vertical",
    })

    # -- Treble --
    add("number", "treble", "Treble", {
        "unit_of_measurement": "dB",
        "state_topic": f"{prefix}/zone1/treble/state",
        "command_topic": f"{prefix}/zone1/treble/set",
        "min": -12, "max": 12, "step": 1,
        "icon": "mdi:music-clef-treble",
    })

    # -- Bass --
    add("number", "bass", "Bass", {
        "unit_of_measurement": "dB",
        "state_topic": f"{prefix}/zone1/bass/state",
        "command_topic": f"{prefix}/zone1/bass/set",
        "min": -12, "max": 12, "step": 1,
        "icon": "mdi:music-clef-bass",
    })

    # -- Balance --
    add("number", "balance", "Balance", {
        "state_topic": f"{prefix}/zone1/balance/state",
        "command_topic": f"{prefix}/zone1/balance/set",
        "min": -6, "max": 6, "step": 1,
        "icon": "mdi:scale-balance",
    })

    # -- Subwoofer Trim --
    add("number", "sub_trim", "Subwoofer Trim", {
        "unit_of_measurement": "dB",
        "state_topic": f"{prefix}/zone1/sub_trim/state",
        "command_topic": f"{prefix}/zone1/sub_trim/set",
        "min": -10, "max": 10, "step": 0.5,
        "icon": "mdi:speaker",
    })

    # -- Lipsync Delay --
    add("number", "lipsync_delay", "Lipsync Delay", {
        "unit_of_measurement": "ms",
        "state_topic": f"{prefix}/zone1/lipsync_delay/state",
        "command_topic": f"{prefix}/zone1/lipsync_delay/set",
        "min": 0, "max": 250, "step": 5,
        "icon": "mdi:timer-outline",
    })

    # -- Compression --
    add("select", "compression", "Compression", {
        "state_topic": f"{prefix}/zone1/compression/state",
        "command_topic": f"{prefix}/zone1/compression/set",
        "options": list(COMPRESSION_MAP.values()),
        "icon": "mdi:compress",
    })

    # -- Decode Mode 2ch --
    add("select", "decode_mode_2ch", "Decode Mode (2ch)", {
        "state_topic": f"{prefix}/zone1/decode_mode_2ch/state",
        "command_topic": f"{prefix}/zone1/decode_mode_2ch/set",
        "options": list(DECODE_2CH_MAP.values()),
        "icon": "mdi:surround-sound-2-0",
    })

    # -- Decode Mode MCH --
    add("select", "decode_mode_mch", "Decode Mode (MCH)", {
        "state_topic": f"{prefix}/zone1/decode_mode_mch/state",
        "command_topic": f"{prefix}/zone1/decode_mode_mch/set",
        "options": list(DECODE_MCH_MAP.values()),
        "icon": "mdi:surround-sound-5-1",
    })

    # -- HDMI Output --
    add("select", "hdmi_output", "HDMI Output", {
        "state_topic": f"{prefix}/zone1/hdmi_output/state",
        "command_topic": f"{prefix}/zone1/hdmi_output/set",
        "options": list(HDMI_OUTPUT_MAP.values()),
        "icon": "mdi:hdmi-port",
    })

    # -- Display Brightness --
    add("select", "display_brightness", "Display Brightness", {
        "state_topic": f"{prefix}/zone1/display_brightness/state",
        "command_topic": f"{prefix}/zone1/display_brightness/set",
        "options": list(BRIGHTNESS_MAP.values()),
        "icon": "mdi:brightness-6",
    })

    # -- Sensors (read-only) --
    add("sensor", "incoming_audio", "Incoming Audio Format", {
        "state_topic": f"{prefix}/zone1/incoming_audio/state",
        "icon": "mdi:surround-sound",
    })

    add("sensor", "incoming_sample_rate", "Incoming Sample Rate", {
        "state_topic": f"{prefix}/zone1/incoming_sample_rate/state",
        "icon": "mdi:waveform",
    })

    add("sensor", "video_output_res", "Video Output Resolution", {
        "state_topic": f"{prefix}/zone1/video_output_res/state",
        "icon": "mdi:television",
    })

    add("sensor", "headphones", "Headphones Connected", {
        "state_topic": f"{prefix}/zone1/headphones/state",
        "icon": "mdi:headphones",
    })

    add("sensor", "menu_status", "Menu Status", {
        "state_topic": f"{prefix}/zone1/menu_status/state",
        "icon": "mdi:menu",
    })

    add("sensor", "network_playback", "Network Playback", {
        "state_topic": f"{prefix}/zone1/network_playback/state",
        "icon": "mdi:play-network",
    })

    add("sensor", "network_playback_name", "Network Playback Name", {
        "state_topic": f"{prefix}/zone1/network_playback_name/state",
        "icon": "mdi:music",
    })

    return entities


# ---------------------------------------------------------------------------
# TCP protocol handler
# ---------------------------------------------------------------------------
class ArcamConnection:
    """Manages the TCP connection and binary protocol."""

    def __init__(self, host: str, port: int = 50000):
        self.host = host
        self.port = port
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._lock = asyncio.Lock()
        self._failed = False  # the last attempt to connect
        self._last_sent = 0.0
        self.last_received = 0.0
        self.on_alive: Optional[Callable] = None  # called for the first packet
        self._alive = False
        # Already logged. The one in here is normal: no network source selected
        self._rejected = {(CommandCode.NETWORK_PLAYBACK, AnswerCode.COMMAND_INVALID_NOW)}
        self._response_handlers: dict[int, list[Callable]] = {}

    @property
    def connected(self) -> bool:
        return self._writer is not None and not self._writer.is_closing()

    async def connect(self) -> bool:
        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(self.host, self.port), timeout=10
            )
            self.last_received = time.monotonic()
            self._alive = False
            self._failed = False
            log.info("Connected to AVR850 at %s:%d", self.host, self.port)
            return True
        except (OSError, asyncio.TimeoutError) as e:
            # Once, not every few seconds while the receiver is off
            log.log(logging.DEBUG if self._failed else logging.WARNING,
                    "AVR connection failed, trying again until it works: %s",
                    str(e) or "timed out")
            self._failed = True
            return False

    async def disconnect(self):
        if self._writer:
            try:
                # abort, not close: a dead receiver never takes what is still
                # waiting to be sent, and close() would wait for that
                self._writer.transport.abort()
                await self._writer.wait_closed()
            except Exception:
                pass
            self._writer = None
            self._reader = None

    def on_response(self, cc: int, handler: Callable):
        """Register a handler for responses with a given command code."""
        self._response_handlers.setdefault(cc, []).append(handler)

    async def send_command(self, zone: int, cc: int, data: bytes) -> bool:
        """Send a command packet. Returns True if sent successfully."""
        return await self.send_raw(build_command(zone, cc, data))

    async def send_raw(self, pkt: bytes) -> bool:
        if not self.connected:
            return False
        async with self._lock:
            wait = self._last_sent + COMMAND_GAP - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            if not self.connected:
                return False
            self._last_sent = time.monotonic()
            try:
                self._writer.write(pkt)
                await asyncio.wait_for(self._writer.drain(), SEND_TIMEOUT)
                log.debug("TX: %s", pkt.hex(" "))
                return True
            except (OSError, asyncio.TimeoutError) as e:
                log.warning("Send failed: %s", str(e) or "timed out")
                self._writer.transport.abort()
                return False

    async def read_loop(self):
        """Read and dispatch packets until the connection ends."""
        buf = bytearray()
        waiting_since = 0.0  # when the packet at the start of buf was first seen
        while True:
            timeout = None
            if buf:
                timeout = max(0, waiting_since + PARTIAL_TIMEOUT - time.monotonic())
            try:
                chunk = await asyncio.wait_for(self._reader.read(1024), timeout)
                if not chunk:
                    log.warning("AVR connection closed")
                    return
                self.last_received = time.monotonic()
                skip = 0
            except (OSError, asyncio.TimeoutError) as e:
                if getattr(e, "errno", None) or timeout is None:
                    log.warning("Read error: %s", e)
                    return
                chunk, skip = b"", 1  # not a packet: look for one behind it

            rest = self._parse(buf[skip:] + chunk)
            if not buf or len(rest) != len(buf) + len(chunk):  # another packet is first now
                waiting_since = time.monotonic()
            buf = rest

    def _parse(self, buf: bytearray) -> bytearray:
        """Dispatch all complete packets, return what is left."""
        while True:
            # Find start byte
            try:
                start_idx = buf.index(STX)
            except ValueError:
                buf.clear()
                break

            # Discard anything before start
            if start_idx > 0:
                buf = buf[start_idx:]

            # Need at least: STX + ZN + CC + AC + DL = 5 bytes to know length
            if len(buf) < 5:
                break

            # 0x21 is also a valid data byte: check that this is a header
            if buf[1] not in (1, 2) or buf[3] not in ANSWER_CODES:
                buf = buf[1:]
                continue

            dl = buf[4]
            packet_len = 5 + dl + 1  # STX ZN CC AC DL + data + ETX

            if len(buf) < packet_len:
                break

            pkt = bytes(buf[:packet_len])

            if pkt[-1] != ETX:
                # Not a real packet start (0x21 is also a valid data
                # byte): drop one byte and look for the next one.
                log.warning("Packet missing ETX: %s", pkt.hex(" "))
                buf = buf[1:]
                continue
            buf = buf[packet_len:]
            if not self._alive:
                self._alive = True
                if self.on_alive:
                    self.on_alive()

            zone = pkt[1]
            cc = pkt[2]
            ac = pkt[3]
            data = pkt[5:5 + dl]

            log.debug("RX: zone=%d cc=0x%02X ac=0x%02X data=%s",
                      zone, cc, ac, data.hex(" "))

            if ac != AnswerCode.STATUS_UPDATE and (cc, ac) not in self._rejected:
                self._rejected.add((cc, ac))
                log.warning("AVR rejected command 0x%02X: %s (logged once)",
                            cc, AnswerCode(ac).name)

            # Dispatch to handlers
            for handler in self._response_handlers.get(cc, []):
                try:
                    handler(zone, cc, ac, data)
                except Exception:
                    log.exception("Handler error for cc=0x%02X", cc)
        return buf


# ---------------------------------------------------------------------------
# Main bridge
# ---------------------------------------------------------------------------
class ArcamMQTTBridge:
    """Orchestrates the AVR connection, state tracking, and MQTT."""

    def __init__(self, config: dict):
        # The main zone's last volume command: what it asked for (None = a step), and until when
        # its confirmation may still be on the way
        self._volume_asked: tuple[Optional[int], float] = (None, 0.0)
        self.cfg = config
        self.state = ArcamState()
        self.conn = ArcamConnection(
            config["arcam_host"], config.get("arcam_port", 50000)
        )
        self.conn.on_alive = self._on_receiver_alive
        self.prefix = config.get("mqtt_topic_prefix", "arcam_avr850")
        self._mqtt = None  # paho client
        self._running = False
        self._pending: list[tuple] = []  # (time, command) from MQTT, in order
        self._pending_event = asyncio.Event()
        self._powered_on = asyncio.Event()
        self._last: dict[str, str] = {}  # last value per topic, for MQTT reconnects
        self._published: dict[str, tuple] = {}  # value and time per topic

        # Register all response handlers
        self._register_handlers()

    # ---- MQTT setup ----

    def _setup_mqtt(self):
        import paho.mqtt.client as mqtt

        self._loop = asyncio.get_running_loop()

        client = mqtt.Client(
            client_id=f"{self.prefix}_bridge",
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        )
        if self.cfg.get("mqtt_user"):
            client.username_pw_set(
                str(self.cfg["mqtt_user"]), str(self.cfg.get("mqtt_pass") or "")
            )
        client.will_set(f"{self.prefix}/status", "offline", retain=True)
        # An exception in one of these would end paho's thread
        client.on_connect = self._logged(self._on_mqtt_connect)
        client.on_message = self._logged(self._on_mqtt_message)
        host = self.cfg.get("mqtt_host", "localhost")
        port = self.cfg.get("mqtt_port", 1883)
        try:
            client.connect(host, port)
        except OSError as e:
            sys.exit(f"Cannot connect to the MQTT broker at {host}:{port}: {e}")
        self._mqtt = client

    @staticmethod
    def _logged(callback: Callable) -> Callable:
        def wrapper(*args, **kwargs):
            try:
                callback(*args, **kwargs)
            except Exception:
                log.exception("Error in MQTT callback")
        return wrapper

    def _on_mqtt_connect(self, client, userdata, flags, rc, properties=None):
        if rc.is_failure:
            log.error("MQTT connection refused: %s", rc)
            return
        log.info("MQTT connected")
        # Subscribe to all command topics
        client.subscribe(f"{self.prefix}/+/+/set")
        client.subscribe(f"{self.prefix}/command")
        self._publish_discovery()
        # The broker published our last will ("offline") if the connection was
        # lost, and missed everything that changed meanwhile. Done on the event
        # loop, where all other states are published, so nothing is overtaken.
        self._loop.call_soon_threadsafe(self._republish)

    def _republish(self):
        for topic, value in self._last.items():
            self._mqtt.publish(topic, value, retain=True)

    def _on_mqtt_message(self, client, userdata, msg):
        """Handle incoming MQTT commands."""
        topic = msg.topic
        if len(msg.payload) > COMMAND_MAX_SIZE:
            log.warning("Ignoring oversized command: %s", topic)
            return
        payload = msg.payload.decode("utf-8", errors="replace").strip()
        if msg.retain:
            # Would be carried out again at every start
            log.warning("Ignoring retained command: %s = %s", topic, payload)
            return
        log.info("MQTT command: %s = %s", topic, payload)

        # Without the prefix, which may contain slashes itself
        parts = topic[len(self.prefix) + 1:].split("/")

        if parts == ["command"]:
            try:
                item = ("raw", 0, "", bytes.fromhex(payload))
            except ValueError:
                log.warning("Invalid raw command: %s", payload)
                return
        elif len(parts) == 3 and parts[2] == "set":
            zone = {"zone1": 1, "zone2": 2}.get(parts[0])
            if zone is None:
                log.warning("Unknown zone: %s", topic)
                return
            item = ("cmd", zone, parts[1], payload)
        else:
            return
        self._loop.call_soon_threadsafe(self._enqueue, item)

    def _enqueue(self, item: tuple):
        if not self.state.connected:
            # Not kept for later: nobody expects a volume change from yesterday
            log.warning("Receiver not connected, command dropped")
            return
        # What the new command makes pointless: older volumes (a slider being
        # dragged) and steps, and everything before a power off
        zone, entity, payload = item[1:]
        if entity == "volume":
            self._pending = [(t, i) for t, i in self._pending
                             if i[1] != zone or i[2] not in ("volume", "volume_step")]
        elif entity == "power" and payload == "OFF":
            self._pending = [(t, i) for t, i in self._pending if i[1] != zone]
        self._pending.append((time.monotonic(), item))
        if len(self._pending) > COMMAND_MAX_QUEUED:
            log.warning("Too many commands, dropping the oldest")
            del self._pending[0]
        self._pending_event.set()

    def _publish_discovery(self):
        device_info = {
            "identifiers": ["arcam_avr850"],
            "name": "Arcam AVR850",
            "manufacturer": "Arcam",
            "model": "AVR850",
        }
        entities = ha_discovery_entities(self.prefix, device_info)
        for entity in entities:
            self._mqtt.publish(
                entity["topic"],
                json.dumps(entity["payload"]),
                retain=True,
            )
        log.info("Published HA MQTT discovery for %d entities", len(entities))

    def _publish(self, topic: str, value: Any):
        value, now = str(value), time.monotonic()
        self._last[topic] = value
        before = self._published.get(topic)
        if before and before[0] == value and now - before[1] < 1:
            return  # the same again within a second
        if self._mqtt and self._mqtt.is_connected():
            self._published[topic] = (value, now)
            self._mqtt.publish(topic, value, retain=True)

    def _publish_state(self, subtopic: str, value: Any):
        self._publish(f"{self.prefix}/{subtopic}", value)

    # ---- Response handlers ----
    # For values that aren't among an entity's options, "None" is published, which
    # Home Assistant shows as unknown.

    @staticmethod
    def _zone1_only(handler: Callable) -> Callable:
        """For settings that are published for the main zone only."""
        def wrapper(zone, cc, ac, data):
            if zone == 1:
                handler(zone, cc, ac, data)
        return wrapper

    def _register_handlers(self):
        c = self.conn
        c.on_response(CommandCode.POWER, self._handle_power)
        c.on_response(CommandCode.VOLUME, self._handle_volume)
        c.on_response(CommandCode.MUTE, self._handle_mute)
        c.on_response(CommandCode.CURRENT_SOURCE, self._handle_source)
        c.on_response(CommandCode.DIRECT_MODE, self._zone1_only(self._handle_direct_mode))
        c.on_response(CommandCode.DECODE_MODE_2CH, self._zone1_only(self._handle_decode_2ch))
        c.on_response(CommandCode.DECODE_MODE_MCH, self._zone1_only(self._handle_decode_mch))
        c.on_response(CommandCode.DISPLAY_BRIGHTNESS, self._zone1_only(self._handle_brightness))
        c.on_response(CommandCode.HEADPHONES, self._zone1_only(self._handle_headphones))
        c.on_response(CommandCode.TREBLE, self._zone1_only(self._handle_treble))
        c.on_response(CommandCode.BASS, self._zone1_only(self._handle_bass))
        c.on_response(CommandCode.BALANCE, self._zone1_only(self._handle_balance))
        c.on_response(CommandCode.ROOM_EQ, self._zone1_only(self._handle_room_eq))
        c.on_response(CommandCode.DOLBY_VOLUME, self._zone1_only(self._handle_dolby_volume))
        c.on_response(CommandCode.DOLBY_LEVELLER, self._zone1_only(self._handle_dolby_leveller))
        c.on_response(CommandCode.DOLBY_VOLUME_CAL_OFFSET, self._zone1_only(self._handle_dolby_cal))
        c.on_response(CommandCode.SUB_TRIM, self._zone1_only(self._handle_sub_trim))
        c.on_response(CommandCode.LIPSYNC_DELAY, self._zone1_only(self._handle_lipsync))
        c.on_response(CommandCode.COMPRESSION, self._zone1_only(self._handle_compression))
        c.on_response(CommandCode.INCOMING_AUDIO_FORMAT, self._zone1_only(self._handle_audio_format))
        c.on_response(CommandCode.INCOMING_AUDIO_SAMPLE_RATE, self._zone1_only(self._handle_sample_rate))
        c.on_response(CommandCode.VIDEO_OUTPUT_RES, self._zone1_only(self._handle_video_res))
        c.on_response(CommandCode.VIDEO_OUTPUT_SWITCHING, self._zone1_only(self._handle_hdmi_output))
        c.on_response(CommandCode.MENU_STATUS, self._zone1_only(self._handle_menu_status))
        c.on_response(CommandCode.NETWORK_PLAYBACK, self._zone1_only(self._handle_network_playback))

    def _handle_power(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        on = data[0] == 0x01
        if zone == 1 and on and self.state.power[1] is False:
            self._powered_on.set()
        self.state.power[zone] = on
        zn = f"zone{zone}"
        self._publish_state(f"{zn}/power/state", "ON" if on else "OFF")

    def _handle_volume(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        vol = data[0]
        if vol > 99:
            log.warning("Ignoring impossible volume %d", vol)
            return
        self.state.volume[zone] = vol
        self._publish_state(f"zone{zone}/volume/state", vol)

    def _handle_mute(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        muted = data[0] == 0x00  # 0x00 = muted, 0x01 = not muted
        self.state.muted[zone] = muted
        self._publish_state(f"zone{zone}/mute/state", "ON" if muted else "OFF")

    def _handle_source(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        src = SOURCE_MAP.get(data[0])
        self.state.source[zone] = src
        self._publish_state(f"zone{zone}/source/state", src)

    def _handle_direct_mode(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        on = data[0] == 0x01
        self._publish_state("zone1/direct_mode/state", "ON" if on else "OFF")

    def _handle_decode_2ch(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        mode = DECODE_2CH_MAP.get(data[0])
        self.state.decode_mode_2ch = mode
        self._publish_state("zone1/decode_mode_2ch/state", mode)

    def _handle_decode_mch(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        mode = DECODE_MCH_MAP.get(data[0])
        self.state.decode_mode_mch = mode
        self._publish_state("zone1/decode_mode_mch/state", mode)

    def _handle_brightness(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        val = BRIGHTNESS_MAP.get(data[0])
        self._publish_state("zone1/display_brightness/state", val)

    def _handle_headphones(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        connected = data[0] == 0x01
        self._publish_state("zone1/headphones/state",
                            "Connected" if connected else "Disconnected")

    def _handle_treble(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        self._publish_state("zone1/treble/state", decode_signed_byte(data[0]))

    def _handle_bass(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        self._publish_state("zone1/bass/state", decode_signed_byte(data[0]))

    def _handle_balance(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        self._publish_state("zone1/balance/state", decode_signed_byte(data[0]))

    def _handle_room_eq(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        val_map = {0x00: "OFF", 0x01: "ON", 0x02: "OFF"}
        state = val_map.get(data[0], "OFF")
        self._publish_state("zone1/room_eq/state", state)

    def _handle_dolby_volume(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        on = data[0] == 0x01
        self._publish_state("zone1/dolby_volume/state", "ON" if on else "OFF")

    def _handle_dolby_leveller(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        # Not as documented: a real AVR850 reports one more than was set.
        # 0xFF: leveller off
        level = None if data[0] == 0xFF else max(0, data[0] - 1)
        self._publish_state("zone1/dolby_leveller/state", level)

    def _handle_dolby_cal(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        # Not as documented: a real AVR850 reports 0 to 30 for -15 to +15 dB
        self._publish_state("zone1/dolby_cal_offset/state", data[0] - 15)

    def _handle_sub_trim(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        raw = data[0]
        if raw & 0x80:
            db = -(raw & 0x7F) * 0.5
        else:
            db = raw * 0.5
        self._publish_state("zone1/sub_trim/state", db)

    def _handle_lipsync(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        ms = data[0] * 5
        self._publish_state("zone1/lipsync_delay/state", ms)

    def _handle_compression(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        val = COMPRESSION_MAP.get(data[0])
        self._publish_state("zone1/compression/state", val)

    def _handle_audio_format(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 2:
            return
        fmt = AUDIO_FORMAT_MAP.get(data[0], f"Unknown (0x{data[0]:02X})")
        self._publish_state("zone1/incoming_audio/state", fmt)

    def _handle_sample_rate(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        rate = SAMPLE_RATE_MAP.get(data[0], "Unknown")
        self._publish_state("zone1/incoming_sample_rate/state", rate)

    def _handle_video_res(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        res = VIDEO_RES_MAP.get(data[0], f"Unknown (0x{data[0]:02X})")
        self._publish_state("zone1/video_output_res/state", res)

    def _handle_hdmi_output(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        val = HDMI_OUTPUT_MAP.get(data[0])
        self.state.hdmi_output = val
        self._publish_state("zone1/hdmi_output/state", val)

    def _handle_menu_status(self, zone, cc, ac, data):
        if ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        status = MENU_STATUS_MAP.get(data[0], f"Unknown (0x{data[0]:02X})")
        self._publish_state("zone1/menu_status/state", status)

    def _handle_network_playback(self, zone, cc, ac, data):
        if ac == AnswerCode.COMMAND_INVALID_NOW:  # another source or a menu
            data = bytes([0xFF])
        elif ac != AnswerCode.STATUS_UPDATE or len(data) < 1:
            return
        status = NETWORK_PLAYBACK_MAP.get(data[0], f"Unknown (0x{data[0]:02X})")
        name = data[1:].decode("ascii", errors="replace").strip("\0 ")
        self._publish_state("zone1/network_playback/state", status)
        self._publish_state("zone1/network_playback_name/state", name)

    # ---- Command dispatch ----

    async def _dispatch_command(self, zone: int, entity: str, payload: str):
        """Translate an MQTT command into a TCP packet."""
        c = self.conn

        # Settings that only the remote control codes can change
        rc5_tables = {
            "power": RC5_POWER, "volume_step": RC5_VOLUME_STEP,
            "mute": RC5_MUTE, "source": RC5_SOURCE,
        }
        loudest = self.cfg.get("max_volume", 99)
        if entity == "volume_step" and payload == "UP":
            now = self.state.volume.get(zone)
            if now is not None and now >= loudest:
                log.info("Zone %d stays at %d: max_volume is %d", zone, now, loudest)
                return
        if entity in rc5_tables:
            code = rc5_tables[entity][zone].get(payload)
            if code is None:
                log.warning("Unknown %s value for zone %d: %s",
                            entity, zone, payload)
                return
            if entity == "volume_step" and zone == 1:
                self._volume_asked = (None, time.monotonic() + 1)
            await c.send_command(zone, CommandCode.SIMULATE_RC5, bytes(code))

        elif entity == "volume":
            vol = round(float(payload))
            if not 0 <= vol <= 99:  # not clamped: a mistake shouldn't get loud
                raise ValueError
            if vol > loudest:
                now = self.state.volume.get(zone)
                if now is None or vol >= now:  # quieter than now is fine
                    log.warning("Refused volume %d for zone %d: max_volume is %d", vol, zone, loudest)
                    return
            if zone == 1:
                # One step: the remote's code, so the receiver shows it on its display, which it
                # doesn't for a volume that is set. Only from a volume that is certain: with an
                # answer still on the way, the step could start from another one.
                now = self.state.volume.get(1)
                asked, until = self._volume_asked
                certain = time.monotonic() >= until or (asked is not None and asked == now)
                self._volume_asked = (vol, time.monotonic() + 1)
                if certain and now is not None and abs(vol - now) == 1:
                    code = RC5_VOLUME_STEP[1]["UP" if vol > now else "DOWN"]
                    await c.send_command(1, CommandCode.SIMULATE_RC5, bytes(code))
                    return
            await c.send_command(zone, CommandCode.VOLUME, bytes([vol]))

        elif zone != 1:
            log.warning("%s can only be set for zone 1", entity)

        elif entity in ZONE1_OPTIONS:
            command = ZONE1_OPTIONS[entity].get(payload)
            if command is None:
                log.warning("Unknown %s value: %s", entity, payload)
                return
            await c.send_command(1, command[0], bytes(command[1:]))

        elif entity in ZONE1_NUMBERS:
            cc, low, high, step = ZONE1_NUMBERS[entity]
            value = float(payload)
            if not math.isfinite(value):
                raise ValueError
            value = max(low, min(high, value))
            await c.send_command(1, cc, bytes([encode_signed_byte(round(value / step))]))

        else:
            log.warning("Unknown entity for command: %s", entity)

    # ---- Initial state poll ----

    async def _poll_all_state(self):
        """Request current state for all parameters.

        The critical queries come first and are retried in a second pass if
        there was no usable answer.
        """
        c = self.conn

        # Critical state first (source is most important for UI)
        critical = [
            (1, CommandCode.POWER, bytes([REQUEST_STATUS])),
            (1, CommandCode.CURRENT_SOURCE, bytes([REQUEST_STATUS])),
            (1, CommandCode.VOLUME, bytes([REQUEST_STATUS])),
            (1, CommandCode.MUTE, bytes([REQUEST_STATUS])),
            (1, CommandCode.VIDEO_OUTPUT_SWITCHING, bytes([REQUEST_STATUS])),
            (1, CommandCode.DECODE_MODE_2CH, bytes([REQUEST_STATUS])),
            (1, CommandCode.DECODE_MODE_MCH, bytes([REQUEST_STATUS])),
        ]
        rest = [
            (2, CommandCode.POWER, bytes([REQUEST_STATUS])),
            (2, CommandCode.VOLUME, bytes([REQUEST_STATUS])),
            (2, CommandCode.MUTE, bytes([REQUEST_STATUS])),
            (2, CommandCode.CURRENT_SOURCE, bytes([REQUEST_STATUS])),
            (1, CommandCode.DIRECT_MODE, bytes([REQUEST_STATUS])),
            (1, CommandCode.DISPLAY_BRIGHTNESS, bytes([REQUEST_STATUS])),
            (1, CommandCode.HEADPHONES, bytes([REQUEST_STATUS])),
            (1, CommandCode.TREBLE, bytes([REQUEST_STATUS])),
            (1, CommandCode.BASS, bytes([REQUEST_STATUS])),
            (1, CommandCode.BALANCE, bytes([REQUEST_STATUS])),
            (1, CommandCode.ROOM_EQ, bytes([REQUEST_STATUS])),
            (1, CommandCode.DOLBY_VOLUME, bytes([REQUEST_STATUS])),
            (1, CommandCode.DOLBY_LEVELLER, bytes([REQUEST_STATUS])),
            (1, CommandCode.DOLBY_VOLUME_CAL_OFFSET, bytes([REQUEST_STATUS])),
            (1, CommandCode.SUB_TRIM, bytes([REQUEST_STATUS])),
            (1, CommandCode.LIPSYNC_DELAY, bytes([REQUEST_STATUS])),
            (1, CommandCode.COMPRESSION, bytes([REQUEST_STATUS])),
            (1, CommandCode.INCOMING_AUDIO_FORMAT, bytes([REQUEST_STATUS])),
            (1, CommandCode.INCOMING_AUDIO_SAMPLE_RATE, bytes([REQUEST_STATUS])),
            (1, CommandCode.VIDEO_OUTPUT_RES, bytes([REQUEST_STATUS])),
            (1, CommandCode.MENU_STATUS, bytes([REQUEST_STATUS])),
            (1, CommandCode.NETWORK_PLAYBACK, bytes([REQUEST_STATUS])),
        ]

        for zone, cc, data in critical + rest:
            await c.send_command(zone, cc, data)

        # Wait for responses, then retry critical queries that got no answer
        await asyncio.sleep(1.0)
        retry = []
        if self.state.power.get(1) is None:
            retry.append((1, CommandCode.POWER, bytes([REQUEST_STATUS])))
        if self.state.source.get(1) is None:
            retry.append((1, CommandCode.CURRENT_SOURCE, bytes([REQUEST_STATUS])))
        if self.state.volume.get(1) is None:
            retry.append((1, CommandCode.VOLUME, bytes([REQUEST_STATUS])))
        if self.state.muted.get(1) is None:
            retry.append((1, CommandCode.MUTE, bytes([REQUEST_STATUS])))
        if self.state.hdmi_output is None:
            retry.append((1, CommandCode.VIDEO_OUTPUT_SWITCHING, bytes([REQUEST_STATUS])))
        if self.state.decode_mode_2ch is None:
            retry.append((1, CommandCode.DECODE_MODE_2CH, bytes([REQUEST_STATUS])))
        if self.state.decode_mode_mch is None:
            retry.append((1, CommandCode.DECODE_MODE_MCH, bytes([REQUEST_STATUS])))

        if retry:
            log.info("Retrying %d unanswered critical queries", len(retry))
            for zone, cc, data in retry:
                await c.send_command(zone, cc, data)

    # ---- Main loop ----

    async def run(self):
        self._running = True
        self._setup_mqtt()
        self._mqtt.loop_start()

        reconnect_interval = self.cfg.get("reconnect_interval", 2)
        heartbeat_interval = self.cfg.get("heartbeat_interval", 30)

        while self._running:
            # -- Connect --
            self._publish(f"{self.prefix}/status", "offline")
            self.state.connected = False

            while self._running and not await self.conn.connect():
                log.debug("Retrying in %ds...", reconnect_interval)
                await asyncio.sleep(reconnect_interval)

            if not self._running:
                break

            # "online" is published when the receiver answers, not just accepts
            self.state = ArcamState()
            self._pending.clear()
            self._powered_on.clear()
            self._published.clear()

            # Read while polling, so answers count before the retry pass
            read_task = asyncio.create_task(self.conn.read_loop())
            heartbeat_task = asyncio.create_task(
                self._heartbeat_loop(heartbeat_interval)
            )
            cmd_task = asyncio.create_task(self._command_loop())
            poll_task = asyncio.create_task(self._poll_loop())

            # Wait for disconnect
            done, pending = await asyncio.wait(
                [read_task, heartbeat_task, cmd_task, poll_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            for t in done:
                if not t.cancelled() and t.exception():
                    log.error("Internal error", exc_info=t.exception())
            for t in pending:
                t.cancel()
                try:
                    await t
                except asyncio.CancelledError:
                    pass

            await self.conn.disconnect()
            self.state.connected = False
            self._publish(f"{self.prefix}/status", "offline")

            if self._running:
                log.info("Disconnected, reconnecting in %ds...",
                         reconnect_interval)
                await asyncio.sleep(reconnect_interval)

        self._mqtt.loop_stop()

    def _on_receiver_alive(self):
        self.state.connected = True
        self._publish(f"{self.prefix}/status", "online")

    async def _heartbeat_loop(self, interval: int):
        """Returns, which ends the connection, when the receiver is silent."""
        while True:
            await asyncio.sleep(interval)
            ok = await self.conn.send_command(
                1, CommandCode.HEARTBEAT, bytes([REQUEST_STATUS])
            )
            if not ok:
                return
            # It answers within 3 s, so this is two missed answers
            silent = time.monotonic() - self.conn.last_received
            if silent > 2 * interval + 3:
                log.warning("No answer from the AVR for %ds", silent)
                return

    async def _poll_loop(self, interval: int = 300):
        """Poll everything at the start and after power on, otherwise the
        most important state every `interval` seconds."""
        await self._poll_all_state()
        queries = [
            (1, CommandCode.POWER, bytes([REQUEST_STATUS])),
            (1, CommandCode.CURRENT_SOURCE, bytes([REQUEST_STATUS])),
            (1, CommandCode.VOLUME, bytes([REQUEST_STATUS])),
            (1, CommandCode.MUTE, bytes([REQUEST_STATUS])),
            (1, CommandCode.VIDEO_OUTPUT_SWITCHING, bytes([REQUEST_STATUS])),
            (1, CommandCode.DECODE_MODE_2CH, bytes([REQUEST_STATUS])),
            (1, CommandCode.DECODE_MODE_MCH, bytes([REQUEST_STATUS])),
            (1, CommandCode.INCOMING_AUDIO_FORMAT, bytes([REQUEST_STATUS])),
            (1, CommandCode.INCOMING_AUDIO_SAMPLE_RATE, bytes([REQUEST_STATUS])),
        ]
        while True:
            try:
                await asyncio.wait_for(self._powered_on.wait(), interval)
            except asyncio.TimeoutError:
                pass
            else:
                # The volume may be a different one now, so ask at once
                for cc in (CommandCode.VOLUME, CommandCode.MUTE):
                    await self.conn.send_command(1, cc, bytes([REQUEST_STATUS]))
                await asyncio.sleep(POWER_ON_DELAY)
                self._powered_on.clear()
                await self._poll_all_state()
                continue
            log.debug("Periodic re-poll of critical state")
            for zone, cc, data in queries:
                ok = await self.conn.send_command(zone, cc, data)
                if not ok:
                    return

    async def _command_loop(self):
        """Process commands from the MQTT callback thread."""
        while True:
            await self._pending_event.wait()
            if not self._pending:
                self._pending_event.clear()
                continue
            queued, (kind, zone, entity, payload) = self._pending.pop(0)
            if time.monotonic() - queued > COMMAND_MAX_AGE:
                log.warning("Command waited too long, dropped: %s", entity or kind)
                continue
            try:
                if kind == "raw":
                    await self.conn.send_raw(payload)
                else:
                    await self._dispatch_command(zone, entity, payload)
            except (ValueError, OverflowError):
                log.warning("Invalid %s value: %s", entity, payload)
            except Exception:
                log.exception("Error processing command")

    def stop(self):
        log.info("Shutting down...")
        self._running = False
        # Cancel all running tasks to unblock asyncio.wait
        for task in asyncio.all_tasks():
            if task is not asyncio.current_task():
                task.cancel()


# ---------------------------------------------------------------------------
# Config loading
# ---------------------------------------------------------------------------
def load_config(config_path: Optional[str]) -> dict:
    """Load config from a YAML file and environment variables."""
    config = {}

    if config_path:
        if not HAS_YAML:
            sys.exit("Reading a config file needs PyYAML")
        with open(config_path) as f:
            try:
                config = yaml.safe_load(f) or {}
            except yaml.YAMLError as e:
                sys.exit(f"{config_path}: {e}")
        if not isinstance(config, dict):
            sys.exit(f"{config_path} is not a list of settings")
        config = {k: v for k, v in config.items() if v is not None}
        log.info("Loaded config from %s", config_path)

    # Environment overrides
    env_map = {
        "ARCAM_HOST": "arcam_host",
        "ARCAM_PORT": "arcam_port",
        "MQTT_HOST": "mqtt_host",
        "MQTT_PORT": "mqtt_port",
        "MQTT_USER": "mqtt_user",
        "MQTT_PASS": "mqtt_pass",
        "MQTT_TOPIC_PREFIX": "mqtt_topic_prefix",
        "RECONNECT_INTERVAL": "reconnect_interval",
        "HEARTBEAT_INTERVAL": "heartbeat_interval",
        "MAX_VOLUME": "max_volume",
    }
    for env_key, cfg_key in env_map.items():
        val = os.environ.get(env_key)
        if val is not None:
            config[cfg_key] = val

    # Defaults
    if not config.get("arcam_host"):
        sys.exit("arcam_host is not set (config file or ARCAM_HOST)")
    config.setdefault("arcam_port", 50000)
    config.setdefault("mqtt_host", "localhost")
    config.setdefault("mqtt_port", 1883)
    config.setdefault("mqtt_topic_prefix", "arcam_avr850")
    config.setdefault("reconnect_interval", 2)
    config.setdefault("heartbeat_interval", 30)
    config.setdefault("max_volume", 99)

    for key, high in (("arcam_port", 65535), ("mqtt_port", 65535),
                      ("reconnect_interval", 3600), ("heartbeat_interval", 3600),
                      ("max_volume", 99)):
        try:
            config[key] = int(config[key])
        except (TypeError, ValueError):
            sys.exit(f"{key} must be a whole number")
        if not 1 <= config[key] <= high:
            sys.exit(f"{key} must be between 1 and {high}")
    config["mqtt_topic_prefix"] = prefix = str(config["mqtt_topic_prefix"]).strip("/")
    if not prefix or "+" in prefix or "#" in prefix:
        sys.exit("mqtt_topic_prefix must not be empty or contain + or #")

    return config


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
async def main(config: dict):
    log.info("Starting Arcam AVR850 MQTT bridge %s", VERSION)
    log.info("  AVR: %s:%d", config["arcam_host"], config["arcam_port"])
    log.info("  MQTT: %s:%d", config["mqtt_host"], config["mqtt_port"])

    bridge = ArcamMQTTBridge(config)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, bridge.stop)

    await bridge.run()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Arcam AVR850 to MQTT bridge")
    parser.add_argument("--config", metavar="FILE", help="YAML config file")
    parser.add_argument("--debug", action="store_true", help="log all packets")
    args = parser.parse_args()
    if args.debug:
        log.setLevel(logging.DEBUG)
    try:
        asyncio.run(main(load_config(args.config)))
    except asyncio.CancelledError:
        pass
