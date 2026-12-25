"use strict";
// Runs the extension with stand-ins for Roon and MQTT. Run: node --test tests/test_roon_extension.js
const { test, mock } = require("node:test");
mock.timers.enable({ apis: ["setTimeout"] });
const assert = require("node:assert");
const Module = require("node:module");
const path = require("node:path");

const published = [];
const handlers = {};
let options, device, connectOptions;

const stubs = {
    "node-roon-api": class {
        constructor(o) { options = o; }
        init_services() {}
        start_discovery() {}
    },
    "node-roon-api-status": class { set_status() {} },
    "node-roon-api-volume-control": class {
        new_device(d) { device = d; return { update_state(s) { device.last = s; }, destroy() {} }; }
    },
    "mqtt": { connect: (o) => (connectOptions = o, {
        on: (event, fn) => { handlers[event] = fn; },
        publish: (topic, value) => published.push([topic, value]),
        subscribe() {},
    }) },
    "yaml": { parse: () => ({}) },
};
const load = Module._load;
Module._load = (name, ...rest) => stubs[name] || load(name, ...rest);
process.env.ARCAM_CONFIG = path.join(__dirname, "../config.yaml.example");
require("../roon-extension/index.js");

const req = { send_complete() {} };
const P = "arcam_avr850/zone1";
const sent = (fn) => { published.length = 0; fn(); return published.slice(); };

const say = (topic, value) => handlers.message(topic, Buffer.from(value));

test("nothing is sent until the receiver is connected", () => {
    options.core_paired({ display_name: "test" });
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 90)), []);
    assert.deepStrictEqual(sent(() => device.set_mute(req, "on")), []);
    assert.strictEqual(connectOptions.queueQoSZero, false);
    assert.strictEqual(connectOptions.reconnectOnConnackError, true);
    assert.strictEqual(connectOptions.port, 1883);
});

test("volume", () => {
    say("arcam_avr850/status", "online");
    say(`${P}/power/state`, "ON");
    // The current volume isn't known yet: no steps
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 1)), [[`${P}/volume/set`, "1"]]);
    say(`${P}/volume/state`, "1");
    say(`${P}/volume/state`, "40");
    assert.strictEqual(device.last.volume_value, 40);
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 41)), [[`${P}/volume_step/set`, "UP"]]);
    assert.strictEqual(device.last.volume_value, 40);       // not before it is confirmed
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 41)), [[`${P}/volume/set`, "41"]]);
    say(`${P}/volume/state`, "41");
    assert.strictEqual(device.last.volume_value, 41);
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 20)), [[`${P}/volume/set`, "20"]]);
    say(`${P}/volume/state`, "20");
    for (const bad of [100, -1, NaN, "5", undefined]) {
        assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", bad)), []);
    }
});

test("relative changes are steps, whatever the volume seems to be", () => {
    const steps = (n, dir) => Array(n).fill([`${P}/volume_step/set`, dir]);
    say(`${P}/volume/state`, "200");
    say(`${P}/volume/state`, "loud");
    assert.strictEqual(device.last.volume_value, 20);
    assert.deepStrictEqual(sent(() => device.set_volume(req, "relative", -2)), steps(2, "DOWN"));
    assert.deepStrictEqual(sent(() => device.set_volume(req, "relative_step", 1)), steps(1, "UP"));
    assert.deepStrictEqual(sent(() => device.set_volume(req, "relative", 60)), steps(5, "UP"));
    assert.deepStrictEqual(sent(() => device.set_volume(req, "relative", "5")), []);
});

test("a request the receiver ignored is forgotten", () => {
    say(`${P}/volume/state`, "40");
    device.set_volume(req, "absolute", 70);
    mock.timers.tick(3000);
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 39)), [[`${P}/volume_step/set`, "DOWN"]]);
    say(`${P}/volume/state`, "39");
});

test("no step while a newer volume is on its way", () => {
    device.set_volume(req, "absolute", 45);
    device.set_volume(req, "absolute", 60);
    say(`${P}/volume/state`, "45");
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 46)), [[`${P}/volume/set`, "46"]]);
    say(`${P}/volume/state`, "46");
});

test("mute", () => {
    const set = (mode) => sent(() => device.set_mute(req, mode));
    const state = (value) => say(`${P}/mute/state`, value);
    assert.deepStrictEqual(set("on"), [[`${P}/mute/set`, "ON"]]);
    // Shown at once, and as a boolean: Roon ignores anything else
    assert.strictEqual(device.last.is_muted, true);
    state("ON");
    assert.deepStrictEqual(set("on"), [[`${P}/mute/set`, "ON"]]);
    assert.deepStrictEqual(set("toggle"), [[`${P}/mute/set`, "OFF"]]);
    assert.strictEqual(device.last.is_muted, false);
    state("OFF");
    state("ON");                                            // from the remote control
    assert.strictEqual(device.last.is_muted, true);
    state("OFF");
});

test("quick mute presses don't flicker", () => {
    device.set_mute(req, "on");
    device.set_mute(req, "off");
    say(`${P}/mute/state`, "ON");                           // the answer to the first
    assert.strictEqual(device.last.is_muted, false);
    say(`${P}/mute/state`, "OFF");
    assert.strictEqual(device.last.is_muted, false);
});

test("a refused mute is taken back", () => {
    device.set_mute(req, "on");
    assert.strictEqual(device.last.is_muted, true);
    mock.timers.tick(3000);
    assert.strictEqual(device.last.is_muted, false);
});

test("a broker that is away is logged once", () => {
    const log = mock.method(console, "error", () => {});
    for (let i = 0; i < 3; i++) handlers.error(Object.assign(new Error(""), { code: "ECONNREFUSED" }));
    assert.strictEqual(log.mock.callCount(), 1);
    assert.match(log.mock.calls[0].arguments.join(" "), /ECONNREFUSED/);
    log.mock.restore();
});

test("offline again", () => {
    handlers.close();
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 90)), []);
});

test("a volume from before a reconnect or power change is not a base for steps", () => {
    say("arcam_avr850/status", "offline");
    say(`${P}/volume/state`, "40");
    say("arcam_avr850/status", "online");
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 41)), [[`${P}/volume/set`, "41"]]);
    say(`${P}/volume/state`, "41");
    say(`${P}/power/state`, "OFF");
    say(`${P}/power/state`, "ON");
    assert.deepStrictEqual(sent(() => device.set_volume(req, "absolute", 42)), [[`${P}/volume/set`, "42"]]);
});
