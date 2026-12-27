# arcam-avr850-mqtt

Control an Arcam AVR850 from Home Assistant, Roon or anything else that speaks MQTT.

The bridge keeps one network connection to the receiver and publishes its state to MQTT. The receiver reports changes
itself, so turning the volume knob or using the remote shows up at once. Home Assistant finds all entities through MQTT
discovery. An optional Roon extension makes the receiver a volume control in Roon.

**Tested only on an AVR850.** Arcam documents the same protocol for the AV860, AVR550, AVR390 and SR250, so they may
work, but nobody has tried. The Zone 2 commands follow Arcam's document and are untested on a real receiver.

## What you can control

- Power, volume, mute and source, for the main zone and Zone 2
- Room EQ (Dirac), direct mode, decode modes for stereo and multichannel
- Dolby Volume, leveller and calibration offset; compression
- Treble, bass, balance, subwoofer trim, lipsync delay
- HDMI output, display brightness

Read-only: incoming audio format and sample rate, video output resolution, headphones, menu, network playback.

**Do you need it?** If Home Assistant is the only thing that controls your receiver and power, volume and source are
enough, use its built-in Arcam FMJ integration. This bridge is for more settings, and for sharing the receiver's only
connection between Home Assistant, Roon and other programs.

## Before you start

- A Linux machine with systemd 251 or newer (such as Debian 12). It is not a Home Assistant add-on.

- **The receiver accepts only one connection at a time.** Remove Home Assistant's built-in Arcam integration and any
  other app that connects to it.
- Turn on IP control on the receiver: General Setup → Control → On.
- Give the receiver a fixed address in your router.
- You need an MQTT broker, Python 3.10 or newer, and Node.js 20 or newer for the Roon extension
  (Debian 13 has it, Debian 12 does not). For Home Assistant, version 2025.10
  or newer with the MQTT integration set up.

## Installation

```sh
sudo apt install git python3-venv
sudo git clone https://github.com/cyberdickerchen/arcam-avr850-mqtt.git /opt/arcam-avr850-mqtt
cd /opt/arcam-avr850-mqtt
sudo python3 -m venv venv
sudo venv/bin/pip install -r requirements.txt

sudo install -D -m 600 config.yaml.example /etc/arcam-avr850-mqtt/config.yaml
sudo nano /etc/arcam-avr850-mqtt/config.yaml        # receiver address, MQTT login

sudo cp systemd/arcam-avr850-mqtt.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now arcam-avr850-mqtt
sudo journalctl -u arcam-avr850-mqtt -f
```

The log should say `MQTT connected` and `Connected to AVR850`. After a change to `config.yaml`, restart the service, and
`arcam-avr850-roon` too if you use it.

The entities then appear in Home Assistant under the device "Arcam AVR850". Those for Zone 2 and a few less common ones
are disabled at first; enable them on the device page.

### One media player in Home Assistant

`homeassistant/arcam_avr850.yaml` combines them into `media_player.arcam_avr850`, with power, volume, mute, source and
sound mode (for stereo input). Copy it into your [packages](https://www.home-assistant.io/docs/configuration/packages/) folder and restart
Home Assistant. It expects the default entity IDs and topic prefix.

### Roon volume control

```sh
sudo apt install nodejs npm
cd /opt/arcam-avr850-mqtt/roon-extension
sudo npm ci
sudo cp ../systemd/arcam-avr850-roon.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now arcam-avr850-roon
```

Enable the extension in Roon under Settings → Extensions. Then open the device settings of the zone that plays through
the receiver and choose "Arcam AVR850" as its volume control. It works through the bridge, so it doesn't take up the
receiver's only connection.

The slider covers the receiver's full range up to 99, so set a volume limit in Roon (or `max_volume`, see below).

## MQTT topics

Most settings have a `state` and a `set` topic, for example:

| Topic | Values |
|---|---|
| `arcam_avr850/status` | `online`, `offline` |
| `arcam_avr850/zone1/power/set` | `ON`, `OFF` |
| `arcam_avr850/zone1/volume/set` | `0` to `99` |
| `arcam_avr850/zone1/volume_step/set` | `UP`, `DOWN` |
| `arcam_avr850/zone1/source/set` | `BD`, `AV`, `NET`, … |
| `arcam_avr850/command` | a raw packet in hex, e.g. `21 01 38 01 01 0D` |

## Good to know

- **Switching on may not work.** The AVR850 used for testing left the network within about 90 seconds of being switched
  off, and then nothing sent over the network reaches it. An infrared blaster does. The bridge keeps trying and
  reconnects when the receiver is back.
- After being switched on, the receiver takes half a minute to a minute before it can be reached over the network. Until
  then, changes from Home Assistant or Roon are refused.
- `max_volume` in `config.yaml` keeps slips on a slider from getting loud: a louder volume is refused, from Home Assistant,
  Roon or MQTT alike, and steps up stop there. The remote control and the knob still go higher.
- The receiver shows a volume on its front display only when it is changed in steps, as by the remote control. So a change by
  one in the main zone is sent as a step; larger ones are set directly and don't light the display.
- Zone 2 has no command to select `DISPLAY`; it is in the list because the receiver might report it.
- Commands sent while the receiver is not connected are dropped, and so are retained commands. Otherwise an old volume
  could come back later.
- One receiver per Home Assistant: the entity IDs are fixed.
- Now and then the receiver stops accepting connections until it is unplugged. That is its firmware; the bridge
  reconnects afterwards.

- The connection to the MQTT broker is not encrypted. Anyone who can publish there can control the receiver, and
  `arcam_avr850/command` passes on any command, including a factory reset. Give the broker a password.

## Something doesn't work?

Stop the service and run the bridge with `--debug`. It then logs every packet, which is what a report about another
model needs:

```sh
sudo systemctl stop arcam-avr850-mqtt
sudo /opt/arcam-avr850-mqtt/venv/bin/python /opt/arcam-avr850-mqtt/arcam_avr850_mqtt.py \
    --config /etc/arcam-avr850-mqtt/config.yaml --debug
```

End it with Ctrl+C and start the service again with `sudo systemctl start arcam-avr850-mqtt`.

## Update

```sh
cd /opt/arcam-avr850-mqtt
sudo git pull
sudo venv/bin/pip install -r requirements.txt
sudo cp systemd/arcam-avr850-mqtt.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl restart arcam-avr850-mqtt
```

With the Roon extension, also run `sudo npm ci` in `roon-extension`, copy its service file, run
`sudo systemctl daemon-reload` and restart `arcam-avr850-roon`.

## Removal

If you don't use the Roon extension, ignore the error about it.

```sh
cd /
sudo systemctl disable --now arcam-avr850-roon arcam-avr850-mqtt
sudo rm -rf /etc/systemd/system/arcam-avr850-{mqtt,roon}.service /etc/arcam-avr850-mqtt \
    /opt/arcam-avr850-mqtt /var/lib/arcam-avr850-roon /var/lib/private/arcam-avr850-roon
sudo systemctl daemon-reload
```

Also delete `arcam_avr850.yaml` from your Home Assistant packages and restart Home Assistant.

The broker keeps the last states and the entity definitions. Delete them with an MQTT client, or with
`mosquitto_sub` from `mosquitto-clients` (add `-u` and `-P` for the login):

```sh
mosquitto_sub -h localhost -t 'arcam_avr850/#' -t 'homeassistant/+/arcam_avr850/#' --remove-retained --retained-only -W 3
```

It lists what it deletes and ends with "Timed out". Adapt the first topic if you changed `mqtt_topic_prefix`.

## Tests

In `/opt/arcam-avr850-mqtt`; the first takes over a minute:

```sh
venv/bin/python -m unittest discover -s tests -v     # needs mosquitto; uses a simulated receiver
node --test tests/test_roon_extension.js
```

## Licence

MIT. Not affiliated with Arcam or Roon Labs.
