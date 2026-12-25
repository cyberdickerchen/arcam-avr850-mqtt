"use strict";

const RoonApi          = require("node-roon-api");
const RoonApiStatus    = require("node-roon-api-status");
const RoonApiVolume    = require("node-roon-api-volume-control");
const mqtt             = require("mqtt");
const fs               = require("fs");
const path             = require("path");
const yaml             = require("yaml");

// --- Configuration ---

const CONFIG_PATH = process.env.ARCAM_CONFIG || path.resolve(__dirname, "../config.yaml");

let config = {
    mqtt_host: "localhost",
    mqtt_port: 1883,
    mqtt_topic_prefix: "arcam_avr850",
};

try {
    // YAML 1.1, as the bridge reads it
    // Without a file, the environment has to do
    const raw = fs.existsSync(CONFIG_PATH) ? fs.readFileSync(CONFIG_PATH, "utf8") : "";
    const parsed = yaml.parse(raw, { version: "1.1" }) || {};
    for (const key of ["mqtt_host", "mqtt_port", "mqtt_user", "mqtt_pass", "mqtt_topic_prefix"]) {
        // The environment wins, as in the bridge
        const value = process.env[key.toUpperCase()] ?? parsed[key];
        if (value !== undefined && value !== null && value !== "") config[key] = String(value);
    }
} catch (e) {
    console.error(`Cannot read ${CONFIG_PATH}: ${e.message}`);
    process.exit(1);
}

const PREFIX = config.mqtt_topic_prefix.replace(/^\/+|\/+$/g, "");
const TOPICS = {
    status:        `${PREFIX}/status`,
    volumeState:   `${PREFIX}/zone1/volume/state`,
    volumeSet:     `${PREFIX}/zone1/volume/set`,
    volumeStepSet: `${PREFIX}/zone1/volume_step/set`,
    muteState:     `${PREFIX}/zone1/mute/state`,
    muteSet:       `${PREFIX}/zone1/mute/set`,
    powerState:    `${PREFIX}/zone1/power/state`,
};

// --- State ---

let currentVolume = 0;
let volumeKnown   = false;
let requestedVolume = null;  // sent to the receiver, not confirmed yet; forgotten after a while
let requestTimer;
const REQUEST_TIMEOUT = 3000;
const MAX_STEPS = 5;
let lastProblem   = null;    // logged once, not every few seconds
let online        = false;   // broker, bridge and receiver all connected
let currentMute   = false;   // as shown in Roon
let receiverMute  = false;   // as reported by the receiver
let muteTimer     = null;    // set while a mute command is unconfirmed
let currentPower  = false;
let volumeDevice  = null;

// --- MQTT ---

const mqttClient = mqtt.connect({
    protocol: "mqtt",
    host: config.mqtt_host,
    port: Number(config.mqtt_port),
    username: config.mqtt_user,
    password: config.mqtt_pass,
    clientId: "roon-extension-arcam",
    reconnectPeriod: 5000,
    reconnectOnConnackError: true,
    queueQoSZero: false,        // never send an old volume after a reconnect
});

mqttClient.on("connect", () => {
    console.log("MQTT connected");
    lastProblem = null;
    mqttClient.subscribe([TOPICS.status, TOPICS.volumeState, TOPICS.muteState, TOPICS.powerState]);
});

mqttClient.on("error", (err) => {
    const problem = err.message || err.code || String(err);
    if (problem !== lastProblem) console.error("MQTT error, trying again until it works:", problem);
    lastProblem = problem;
});

mqttClient.on("close", () => {
    setOnline(false);
});

function setOnline(value) {
    if (value === online) return;
    online = value;
    volumeKnown = volumeKnown && online;
    requestedVolume = null;
    updateRoonStatus();
}

mqttClient.on("message", (topic, payload) => {
    const msg = payload.toString();

    if (topic === TOPICS.status) {
        setOnline(msg === "online");
    } else if (topic === TOPICS.volumeState) {
        if (!/^\d{1,2}$/.test(msg)) return;
        const vol = Number(msg);
        volumeKnown = online && currentPower;   // a retained value from before doesn't count
        if (vol === requestedVolume) requestedVolume = null;
        if (vol !== currentVolume) {
            currentVolume = vol;
            updateRoonState();
            updateRoonStatus();
        }
    } else if (topic === TOPICS.muteState) {
        receiverMute = msg === "ON";
        // While a command is on its way, this may still be the answer to the one before
        if (muteTimer && receiverMute !== currentMute) return;
        showReceiverMute();
    } else if (topic === TOPICS.powerState) {
        const on = msg === "ON";
        if (on !== currentPower) {
            currentPower = on;
            volumeKnown = false;    // it may come back with another one
            updateRoonStatus();
        }
    }
});

function showReceiverMute() {
    clearTimeout(muteTimer);
    muteTimer = null;
    if (receiverMute === currentMute) return;
    currentMute = receiverMute;
    updateRoonState();
}

function updateRoonState() {
    if (!volumeDevice) return;
    volumeDevice.update_state({
        volume_value: currentVolume,
        is_muted:     currentMute,
    });
}

function updateRoonStatus() {
    if (!online) {
        svc_status.set_status("AVR850 not connected", true);
    } else if (currentPower) {
        svc_status.set_status(`Connected – Volume ${currentVolume}`, false);
    } else {
        svc_status.set_status("AVR850 in standby", false);
    }
}

// --- Roon ---

const roon = new RoonApi({
    extension_id:    "io.github.cyberdickerchen.arcam-avr850-mqtt",
    display_name:    "Arcam AVR850 Volume (MQTT)",
    display_version: require("./package.json").version,
    publisher:       "cyberdickerchen",
    email:           "",

    core_paired: function (core) {
        console.log("Roon core paired:", core.display_name);

        volumeDevice = svc_volume.new_device({
            state: {
                display_name:  "Arcam AVR850",
                volume_type:   "number",
                volume_min:    0,
                volume_max:    99,
                volume_step:   1,
                volume_value:  currentVolume,
                is_muted:      currentMute,
            },

            set_volume: function (req, mode, value) {
                if (!online || !Number.isFinite(value)) return req.send_complete("Failed");
                const step = (up) => mqttClient.publish(TOPICS.volumeStepSet, up ? "UP" : "DOWN");

                if (mode !== "absolute") {
                    // As steps, never as a calculated volume: if ours is out of date,
                    // "quieter" could otherwise become louder
                    const steps = Math.min(MAX_STEPS, Math.abs(Math.round(value)));
                    for (let i = 0; i < steps; i++) step(value > 0);
                    return req.send_complete("Success");
                }

                const newVol = Math.round(value);
                if (newVol < 0 || newVol > 99) return req.send_complete("Failed");
                // Roon gets the new volume when the receiver confirms it
                if (volumeKnown && requestedVolume === null && Math.abs(newVol - currentVolume) === 1) {
                    // Single step: the remote's code, so the receiver shows it on its display
                    step(newVol > currentVolume);
                } else {
                    mqttClient.publish(TOPICS.volumeSet, String(newVol));
                }
                requestedVolume = newVol;
                clearTimeout(requestTimer);
                requestTimer = setTimeout(() => { requestedVolume = null; }, REQUEST_TIMEOUT);
                req.send_complete("Success");
            },

            set_mute: function (req, mode) {
                if (!online) return req.send_complete("Failed");
                const mute = mode === "toggle" ? !currentMute : mode === "on";
                mqttClient.publish(TOPICS.muteSet, mute ? "ON" : "OFF");
                // The receiver takes 0.3 s to confirm. Show it at once, and take it
                // back if no confirmation comes
                currentMute = mute;
                clearTimeout(muteTimer);
                muteTimer = setTimeout(showReceiverMute, REQUEST_TIMEOUT);
                updateRoonState();
                req.send_complete("Success");
            },
        });

        updateRoonStatus();
    },

    core_unpaired: function (core) {
        console.log("Roon core unpaired:", core.display_name);
        if (volumeDevice) {
            volumeDevice.destroy();
            volumeDevice = null;
        }
    },
});

const svc_status = new RoonApiStatus(roon, {});
const svc_volume = new RoonApiVolume(roon, {});

roon.init_services({
    provided_services: [svc_status, svc_volume],
});

roon.start_discovery();
console.log("Roon extension started, waiting for core...");
