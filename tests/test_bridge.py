"""End-to-end tests: a fake AVR850 and a private mosquitto broker on free local ports.

Needs mosquitto installed. Run: python -m unittest discover -s tests -v
"""

import asyncio
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

import paho.mqtt.client as mqtt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import arcam_avr850_mqtt as bridge  # noqa: E402

MOSQUITTO = shutil.which("mosquitto") or shutil.which("mosquitto", path="/usr/sbin")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(check, timeout=8):
    end = time.time() + timeout
    while time.time() < end:
        if check():
            return True
        time.sleep(0.02)
    return False


class FakeAVR(threading.Thread):
    """Answers status requests for a few commands and records everything it gets."""

    def __init__(self):
        super().__init__(daemon=True)
        # on, volume 42, not muted, AV, heartbeat
        self.answers = {0x00: 1, 0x0D: 42, 0x0E: 1, 0x1D: 3, 0x25: 0}
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        self.received = []
        self.times = []
        self.conn = None

    def run(self):
        while True:
            try:
                conn, _ = self.server.accept()
                if self.conn:
                    self.conn.close()
                self.conn = conn
            except OSError:
                return
            buf = b""
            while True:
                try:
                    data = self.conn.recv(1024)
                except OSError:
                    break
                if not data:
                    break
                buf += data
                while len(buf) >= 5 and len(buf) >= 5 + buf[3]:
                    n = 5 + buf[3]
                    pkt, buf = buf[:n], buf[n:]
                    self.received.append(pkt)
                    self.times.append(time.monotonic())
                    if pkt[4] == 0xF0 and pkt[2] in self.answers:
                        self.push(pkt[1], pkt[2], self.answers[pkt[2]])

    def close(self):
        self.server.close()
        if self.conn:
            self.conn.close()

    def push(self, zone, cc, *data):
        self.conn.sendall(bytes([0x21, zone, cc, 0, len(data), *data, 0x0D]))


@unittest.skipUnless(MOSQUITTO, "mosquitto is not installed")
class BridgeTest(unittest.TestCase):
    prefix = "arcam_avr850"
    env = {}

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.port = free_port()
        self.start_broker()
        self.addCleanup(lambda: self.stop(self.broker))
        self.avr = FakeAVR()
        self.avr.start()
        self.addCleanup(self.avr.close)
        env = {**os.environ, "ARCAM_HOST": "127.0.0.1", "ARCAM_PORT": str(self.avr.port),
               "MQTT_HOST": "127.0.0.1", "MQTT_PORT": str(self.port), "RECONNECT_INTERVAL": "1"}
        for key in ("MQTT_USER", "MQTT_PASS", "MQTT_TOPIC_PREFIX"):
            env.pop(key, None)
        env.update(self.env)
        self.proc_env = env
        self.proc = subprocess.Popen([sys.executable, os.path.join(ROOT, "arcam_avr850_mqtt.py")],
                                     env=env, stderr=subprocess.DEVNULL)
        self.addCleanup(lambda: self.stop(self.proc))
        self.topics = {}
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.client.reconnect_delay_set(1, 1)
        self.client.on_connect = lambda c, *a: c.subscribe("#")
        self.client.on_message = lambda c, u, m: self.topics.__setitem__(m.topic, m.payload.decode())
        self.client.connect("127.0.0.1", self.port)
        self.client.loop_start()
        self.addCleanup(self.client.loop_stop)
        self.assertTopic("status", "online")
        self.assertTopic("zone1/volume/state", "42")

    def start_broker(self):
        conf = os.path.join(self.tmp.name, "m.conf")
        with open(conf, "w") as f:
            f.write(f"listener {self.port} 127.0.0.1\nallow_anonymous true\npersistence false\n")
        self.broker = subprocess.Popen([MOSQUITTO, "-c", conf], stdout=subprocess.DEVNULL,
                                       stderr=subprocess.DEVNULL)

        def up():
            with socket.socket() as s:
                return s.connect_ex(("127.0.0.1", self.port)) == 0
        self.assertTrue(wait_for(up), "broker did not start")

    @staticmethod
    def stop(proc):
        if proc.poll() is None:
            proc.terminate()
            proc.wait(10)

    def send(self, topic, payload, **kw):
        self.client.publish(f"{self.prefix}/{topic}", payload, **kw)

    def volumes_sent(self):
        return [p[4] for p in list(self.avr.received) if p[2] == 0x0D and p[4] != 0xF0]

    def assertTopic(self, topic, value):
        ok = wait_for(lambda: self.topics.get(f"{self.prefix}/{topic}") == value)
        self.assertTrue(ok, f"{topic} is {self.topics.get(f'{self.prefix}/{topic}')!r}, expected {value!r}")

    def assertSends(self, topic, payload, *packet):
        self.avr.received.clear()
        self.send(topic, payload)
        want = bytes(packet)
        self.assertTrue(wait_for(lambda: want in self.avr.received),
                        f"{topic}={payload}: no {want.hex(' ')}")

    def test_state_and_pushed_changes(self):
        self.assertTopic("zone1/power/state", "ON")
        self.assertTopic("zone1/mute/state", "OFF")
        self.assertTopic("zone1/source/state", "AV")
        self.assertTopic("zone2/volume/state", "42")
        self.avr.push(1, 0x0D, 30)
        self.assertTopic("zone1/volume/state", "30")
        self.avr.push(1, 0x3F, 0x85)
        self.assertTopic("zone1/sub_trim/state", "-2.5")

    def test_commands(self):
        for topic, payload, *packet in (
            ("zone1/volume/set", "35", 0x21, 1, 0x0D, 1, 35, 0x0D),
            ("zone1/power/set", "OFF", 0x21, 1, 8, 2, 0x10, 0x7C, 0x0D),
            ("zone2/power/set", "ON", 0x21, 2, 8, 2, 0x17, 0x7B, 0x0D),
            ("zone1/mute/set", "ON", 0x21, 1, 8, 2, 0x10, 0x1A, 0x0D),
            ("zone1/mute/set", "OFF", 0x21, 1, 8, 2, 0x10, 0x78, 0x0D),
            ("zone1/source/set", "BD", 0x21, 1, 8, 2, 0x10, 0x62, 0x0D),
            ("zone2/source/set", "Follow Zone 1", 0x21, 2, 8, 2, 0x10, 0x14, 0x0D),
            ("zone1/sub_trim/set", "-1.5", 0x21, 1, 0x3F, 1, 0x83, 0x0D),
            ("zone1/bass/set", "-99", 0x21, 1, 0x36, 1, 0x8C, 0x0D),
            ("command", "21 01 38 01 01 0D", 0x21, 1, 0x38, 1, 1, 0x0D),
        ):
            with self.subTest(topic=topic, payload=payload):
                self.assertSends(topic, payload, *packet)

    def test_bad_input_is_survived(self):
        self.send("zone1/volume/set", "loud")
        self.send("zone1/volume/set", "150")
        for value in ("nan", "inf", "-inf"):
            self.send("zone1/volume/set", value)
            self.send("zone1/sub_trim/set", value)
        self.send("command", "00" * 1000)
        self.send("zone1/source/set", "Gramophone")
        self.send("zone7/volume/set", "10")
        for topic in ("room_eq", "dolby_volume", "direct_mode", "power", "mute"):
            self.send(f"zone1/{topic}/set", "on")
            self.send(f"zone1/{topic}/set", "")
        self.send("zone2/treble/set", "3")
        self.avr.received.clear()
        self.assertSends("zone1/volume/set", "20", 0x21, 1, 0x0D, 1, 20, 0x0D)
        self.assertEqual([p.hex() for p in self.avr.received if p[4] != 0xF0 and p[2] != 0x0D], [])
        self.assertEqual(self.volumes_sent(), [20])

    def test_resync_after_garbage(self):
        self.avr.conn.sendall(bytes([0x55, 0x21, 0x00]))
        self.avr.push(1, 0x0D, 33)
        self.assertTopic("zone1/volume/state", "33")

    def test_sigterm(self):
        self.proc.terminate()
        self.assertEqual(self.proc.wait(5), 0)
        self.assertTopic("status", "offline")

    def test_receiver_reconnect(self):
        self.avr.conn.shutdown(socket.SHUT_RDWR)
        self.assertTopic("status", "offline")
        self.avr.received.clear()
        self.send("zone1/volume/set", "90")
        self.assertTopic("status", "online")
        time.sleep(1.5)
        self.assertEqual(self.volumes_sent(), [], "command from before the reconnect was sent")

    def test_retained_command_is_ignored(self):
        self.send("zone1/volume/set", "66", retain=True)
        self.assertTrue(wait_for(lambda: 66 in self.volumes_sent()))   # live: carried out
        self.stop(self.proc)
        self.avr.received.clear()
        self.proc = subprocess.Popen(self.proc.args, env=self.proc_env, stderr=subprocess.DEVNULL)
        self.assertTrue(wait_for(lambda: len(self.avr.received) > 5))
        self.assertEqual(self.volumes_sent(), [])

    def test_commands_are_spaced_and_volume_coalesced(self):
        self.avr.received.clear()
        self.avr.times.clear()
        for volume in range(10, 40):
            self.send("zone1/volume/set", str(volume))
        self.assertTrue(wait_for(lambda: 39 in self.volumes_sent()))
        self.assertLess(len(self.volumes_sent()), 8)
        times = list(self.avr.times)
        self.assertGreater(min(b - a for a, b in zip(times, times[1:])), 0.15)

    def test_one_step_is_sent_as_the_remote_does(self):
        up, down = (bytes([0x21, 1, 0x08, 2, *bridge.RC5_VOLUME_STEP[1][d], 0x0D]) for d in ("UP", "DOWN"))
        self.assertSends("zone1/volume/set", "43", *up)
        self.avr.push(1, 0x0D, 43)
        self.assertTopic("zone1/volume/state", "43")
        self.assertSends("zone1/volume/set", "42", *down)
        # 42 not confirmed: a step could now start from 42 or 43, so the volume is set
        self.assertSends("zone1/volume/set", "44", 0x21, 1, 0x0D, 1, 44, 0x0D)
        self.avr.received.clear()
        self.send("zone1/volume/set", "42")
        self.assertTrue(wait_for(lambda: 42 in self.volumes_sent()))
        self.assertNotIn(down, self.avr.received)
        # nor right after a step from elsewhere
        self.avr.push(1, 0x0D, 42)
        self.assertTopic("zone1/volume/state", "42")
        self.assertSends("zone1/volume_step/set", "UP", *up)
        self.assertSends("zone1/volume/set", "43", 0x21, 1, 0x0D, 1, 43, 0x0D)
        # Zone 2 has no display
        self.assertSends("zone2/volume/set", "43", 0x21, 2, 0x0D, 1, 43, 0x0D)

    def test_newer_commands_overtake_a_backlog(self):
        for _ in range(100):
            self.send("zone1/volume_step/set", "UP")
        time.sleep(0.5)
        self.send("zone1/volume/set", "10")
        self.assertTrue(wait_for(lambda: 10 in self.volumes_sent(), 2))
        self.avr.received.clear()
        time.sleep(1.5)
        self.assertEqual([p.hex() for p in self.avr.received if p[2] == 0x08], [])

    def test_a_broken_packet_does_not_block_the_next(self):
        self.avr.conn.sendall(bytes([0x21, 1, 0x0D, 0, 0xFF]))
        self.avr.push(1, 0x0D, 77)
        self.assertTrue(wait_for(lambda: self.topics.get("arcam_avr850/zone1/volume/state") == "77", 3))

    def test_a_packet_in_pieces(self):
        self.avr.answers = {}                       # nothing in between
        time.sleep(0.3)
        for byte in (0x21, 1, 0x0D, 0, 1, 33, 0x0D):
            self.avr.conn.sendall(bytes([byte]))
            time.sleep(0.05)
        self.assertTopic("zone1/volume/state", "33")

    def test_an_impossible_volume_is_not_reported(self):
        self.avr.push(1, 0x0D, 200)
        self.avr.push(1, 0x35, 4)
        self.assertTopic("zone1/treble/state", "4")
        self.assertTopic("zone1/volume/state", "42")

    def test_zone_2_reports_stay_out_of_zone_1(self):
        self.avr.push(1, 0x35, 2)
        self.assertTopic("zone1/treble/state", "2")
        self.avr.push(2, 0x35, 9)
        self.avr.push(1, 0x36, 1)
        self.assertTopic("zone1/bass/state", "1")
        self.assertTopic("zone1/treble/state", "2")

    def test_values_outside_the_options(self):
        self.avr.push(1, 0x10, 0x0B)
        self.assertTopic("zone1/decode_mode_2ch/state", "None")
        self.avr.push(1, 0x39, 0xFF)
        self.assertTopic("zone1/dolby_leveller/state", "None")

    def test_dolby_values_as_a_real_receiver_reports_them(self):
        self.assertSends("zone1/dolby_leveller/set", "5", 0x21, 1, 0x39, 1, 5, 0x0D)
        self.avr.push(1, 0x39, 6)
        self.assertTopic("zone1/dolby_leveller/state", "5")
        for raw, db in ((0x1D, "14"), (0x0F, "0"), (0x00, "-15")):
            self.avr.push(1, 0x3A, raw)
            self.assertTopic("zone1/dolby_cal_offset/state", db)

    def test_network_playback_name_is_cleared(self):
        self.avr.push(1, 0x1C, 1, *b"Song")
        self.assertTopic("zone1/network_playback_name/state", "Song")
        self.avr.conn.sendall(bytes([0x21, 1, 0x1C, 0x85, 0, 0x0D]))
        self.assertTopic("zone1/network_playback/state", "Not Playing")
        self.assertTopic("zone1/network_playback_name/state", "")

    def test_everything_is_polled_after_power_on(self):
        treble = bytes([0x21, 1, 0x35, 1, 0xF0, 0x0D])
        self.assertTrue(wait_for(lambda: treble in self.avr.received, 12))
        self.avr.push(1, 0x00, 0)
        self.assertTopic("zone1/power/state", "OFF")
        time.sleep(8)                               # let the first poll finish
        self.avr.received.clear()
        self.avr.push(1, 0x00, 1)
        self.assertTrue(wait_for(lambda: treble in self.avr.received, 15))

    def test_broker_restart_restores_state(self):
        self.stop(self.broker)
        self.topics.clear()
        self.start_broker()  # without persistence, so nothing is retained
        self.assertTopic("status", "online")
        self.assertTopic("zone1/volume/state", "42")

    def test_discovery(self):
        topic = "homeassistant/switch/arcam_avr850/power_z1/config"
        self.assertTrue(wait_for(lambda: topic in self.topics))
        config = json.loads(self.topics[topic])
        self.assertEqual(config["default_entity_id"], "switch.arcam_avr850_power_z1")
        self.assertEqual(config["command_topic"], f"{self.prefix}/zone1/power/set")
        self.assertNotIn("enabled_by_default", config)
        topic = topic.replace("power_z1", "power_z2")
        self.assertTrue(wait_for(lambda: topic in self.topics))
        self.assertIs(json.loads(self.topics[topic])["enabled_by_default"], False)


class MaxVolumeTest(BridgeTest):
    """max_volume 60. The inherited tests are not repeated."""
    env = {"MAX_VOLUME": "60"}

    def steps_up(self):
        return [p for p in self.avr.received if p[2] == 0x08 and tuple(p[4:6]) == tuple(bridge.RC5_VOLUME_STEP[1]["UP"])]

    def test_max_volume(self):
        self.avr.received.clear()
        for loud in ("61", "99"):
            self.send("zone1/volume/set", loud)
            self.send("zone2/volume/set", loud)
            time.sleep(0.6)
        self.assertEqual(self.volumes_sent(), [])
        self.assertSends("zone1/volume/set", "60", 0x21, 1, 0x0D, 1, 60, 0x0D)
        # turned up by hand: no step further, but down again also above the limit
        self.avr.push(1, 0x0D, 70)
        self.assertTopic("zone1/volume/state", "70")
        self.avr.received.clear()
        self.send("zone1/volume_step/set", "UP")
        self.send("zone1/volume/set", "71")
        self.assertSends("zone1/volume/set", "65", 0x21, 1, 0x0D, 1, 65, 0x0D)
        self.assertEqual(self.volumes_sent(), [65])
        self.assertEqual(self.steps_up(), [])


class SilentReceiverTest(BridgeTest):
    """Another prefix and a short heartbeat. The inherited tests are not repeated."""
    prefix = "home/arcam"
    env = {"MQTT_TOPIC_PREFIX": "home/arcam", "HEARTBEAT_INTERVAL": "1"}

    def test_prefix_with_slash(self):
        self.assertSends("zone1/volume/set", "35", 0x21, 1, 0x0D, 1, 35, 0x0D)

    def test_silent_receiver_goes_offline(self):
        # The heartbeat alone keeps it up, long after the first poll
        self.assertFalse(wait_for(lambda: self.topics[f"{self.prefix}/status"] == "offline", 15))
        self.avr.answers = {}
        self.assertTrue(wait_for(lambda: self.topics[f"{self.prefix}/status"] == "offline", 12))
        # It accepts the next connection, but that alone doesn't make it online
        self.assertTrue(wait_for(lambda: self.avr.received.clear() or wait_for(lambda: self.avr.received, 1), 5))
        self.assertTopic("status", "offline")
        time.sleep(2)
        self.assertTopic("status", "offline")
        self.avr.answers = {0x25: 0}
        self.assertTopic("status", "online")


for _name in [n for n in vars(BridgeTest) if n.startswith("test_")]:
    setattr(SilentReceiverTest, _name, None)
    setattr(MaxVolumeTest, _name, None)


class UnreachableReceiverTest(unittest.TestCase):
    def test_it_is_logged_once(self):
        connection = bridge.ArcamConnection("127.0.0.1", free_port())

        async def attempts():
            return [await connection.connect() for _ in range(5)]
        with self.assertLogs("arcam_bridge", "WARNING") as logs:
            self.assertEqual(asyncio.run(attempts()), [False] * 5)
        self.assertEqual(len(logs.output), 1)


class HelperTest(unittest.TestCase):
    def test_bad_settings_are_refused(self):
        for bad in ({"HEARTBEAT_INTERVAL": "-5"}, {"RECONNECT_INTERVAL": "0"}, {"MQTT_PORT": "x"},
                    {"MQTT_TOPIC_PREFIX": "a/+"}, {"MQTT_TOPIC_PREFIX": "/"}, {"ARCAM_HOST": ""}, {"MAX_VOLUME": "0"}, {"MAX_VOLUME": "100"}):
            with mock.patch.dict(os.environ, {"ARCAM_HOST": "x", **bad}), self.assertRaises(SystemExit):
                bridge.load_config(None)

    def test_empty_and_numeric_settings(self):
        with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
            f.write("arcam_host: x\nheartbeat_interval:\nreconnect_interval: '7'\nmqtt_topic_prefix: 123\n")
            f.flush()
            with mock.patch.dict(os.environ, clear=True):
                config = bridge.load_config(f.name)
        self.assertEqual((config["heartbeat_interval"], config["reconnect_interval"],
                          config["mqtt_topic_prefix"]), (30, 7, "123"))

    def test_signed_bytes(self):
        for value in range(-20, 21):
            self.assertEqual(bridge.decode_signed_byte(bridge.encode_signed_byte(value)), value)
        self.assertEqual(bridge.encode_signed_byte(-1), 0x81)


if __name__ == "__main__":
    unittest.main()
