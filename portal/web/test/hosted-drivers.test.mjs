// The Portal pages with two hosted drivers: one lists devices with planes and
// projections and serves adapter information, the other publishes resources in
// the shared graph only. All fixtures are synthetic.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import vm from "node:vm";

import { driverNamespace, nativeGlobals } from "./driver-namespace-fixture.mjs";
import { digest, servedCatalog } from "./graph-fixture.mjs";

const source = await readFile(new URL("../src/app.js", import.meta.url), "utf8");
const servedSource = await readFile(new URL("../../static/assets/app.js", import.meta.url), "utf8");

const targetMethod = source.match(/TARGET_CHECK_METHOD = "([^"]+)"/)[1];
const capabilityField = source.match(/env\s*&&\s*env\.data\s*&&\s*env\.data\.(\w+);/)[1];

const devices = [{
  address: 21, device_id: "REG", display_name: "Regulator", manufacturer: "Maker", software_version: "0101",
  projections: [{ plane: "Service", nodes: [{ id: "a", path: "/service/device@REG/method@get_status" }], edges: [{ id: "e", from: "a", to: "a" }] }],
}];
const adapter = {
  firmware_version: "0x31", firmware_checksum: "0x1111", bootloader_version: "0x02", bootloader_checksum: "0x2222",
  hardware_id: "id-fixture", hardware_config: "config-fixture", is_wifi: true, is_ethernet: false, jumper_flags: ["boot", "wifi"],
  info_supported: true, version_response_len: 8, temperature_c: 41, supply_voltage_mv: 4900, bus_voltage_max_dv: 190,
  bus_voltage_min_dv: 170, reset_cause: "power-on", reset_cause_code: 0, restart_count: 3, wifi_rssi_dbm: -60,
  features: 1, jumpers: 171,
  last_identity_query: "2030-01-01T10:00:00Z", last_telemetry_query: "2030-01-01T10:00:01Z",
};

// The first catalog relation, which the physical and energy planes hold.
const definition = servedCatalog().entries[0].Ref;
const resources = [{ asset_id: "asset:second", resource_id: "resource:battery", kind: "resource.battery", planes: ["energy"] }];

// The graph reads serve JSON text, as the gateway does.
function fixtureFetch({ driver, routes = {}, graphFails = false, relations = [] } = {}) {
  const requests = [];
  const reply = (payload) => ({ ok: true, status: 200, json: async () => payload });
  const served = (field, value) => reply({ data: { [field]: JSON.stringify(value) } });
  const fetch = async (url, init) => {
    requests.push(String(url));
    if (!init?.body) {
      const route = Object.keys(routes).find((prefix) => String(url).startsWith(prefix));
      assert.ok(route, `unexpected request ${url}`);
      return reply(routes[route]);
    }
    const { query } = JSON.parse(init.body);
    if (!query.startsWith("query PortalGraph")) return driver.fetch(url, init);
    if (graphFails) return reply({ errors: [{ message: "unavailable" }] });
    if (query.includes("semantic_resources")) return served("semantic_resources", { cut_id: "cut", resources });
    if (query.includes("semantic_element_catalog")) return served("semantic_element_catalog", servedCatalog());
    const edges = [{ from: "resource:battery", to: "resource:module" }, ...relations];
    const walked = [...new Set(["resource:battery", ...edges.flatMap(({ from, to }) => [from, to])])];
    return served("semantic_traversal", {
      catalog: digest("catalog"), completeness: "complete", cut_id: digest("cut"),
      members: [{ asset_id: "asset:second", snapshot_id: digest("snapshot") }],
      entry: { kind: "resource", resource: "resource:battery" },
      resources: walked.map((resource_id, depth) => ({ asset_id: "asset:second", depth, resource_id })),
      relations: edges.map((edge) => ({ asset_id: "asset:second", coherence: "coherent", state: "qualified", definition, ...edge })),
    });
  };
  return { fetch, requests };
}

const element = (extra = {}) => ({
  value: "", textContent: "", innerHTML: "", disabled: false, hidden: false,
  classList: { add() {}, remove() {}, toggle() {} }, querySelector: () => null, querySelectorAll: () => [], ...extra,
});

function page({ attributes = { "query.devices": devices, "query.adapter_hardware_info": adapter }, driver: given, bundle = source, ...options } = {}) {
  const driver = given ?? driverNamespace({ attributes, methods: { [targetMethod]: () => ({}) } });
  const { fetch, requests } = fixtureFetch({ driver, ...options });
  const elements = new Map();
  const at = (role) => {
    if (!elements.has(role)) elements.set(role, element());
    return elements.get(role);
  };
  const streams = [];
  const sandbox = {
    console: { error() {}, log() {}, warn() {} }, HTMLElement: class {}, customElements: { define() {} },
    document: { createElement: () => element({ setAttribute() {}, addEventListener() {} }) },
    AbortController, URLSearchParams, setTimeout: () => 0, clearTimeout() {}, fetch, ...nativeGlobals,
    EventSource: class {
      constructor(url) { this.url = url; this.listeners = {}; streams.push(this); }
      addEventListener(name, listener) { this.listeners[name] = listener; }
      close() {}
    },
  };
  vm.createContext(sandbox);
  vm.runInContext(`${bundle}\nglobalThis.Shell = PortalShell;`, sandbox);
  const shell = new sandbox.Shell();
  shell._graphqlEndpoint = "/graphql";
  shell._semanticGraphqlEndpoint = "/graphql";
  shell.isActiveBootstrapLifecycle = () => true;
  shell.querySelector = (selector) => at(selector.match(/data-role="([^"]+)"/)[1]);
  return { shell, at, requests, streams, sandbox, fetch };
}

test("the device page lists the devices of the drivers and the resources of the graph", async () => {
  const { shell, at, requests } = page();
  await shell.loadRegistryPreview(at("registry-list"));
  assert.match(at("registry-list").innerHTML, /0x15.*Maker Regulator.*sw=0101/);
  assert.match(at("registry-list").innerHTML, /resource\.battery.*resource:battery.*asset=asset:second/);
  assert.ok(!requests.some((url) => url.includes("registry/devices")));
});

test("the device page keeps one side when the other cannot be read", async () => {
  const failed = page({ graphFails: true });
  await failed.shell.loadRegistryPreview(failed.at("registry-list"));
  assert.match(failed.at("registry-list").innerHTML, /Regulator.*Shared graph resources unavailable/);
  const graphOnly = page({ attributes: {} });
  await graphOnly.shell.loadRegistryPreview(graphOnly.at("registry-list"));
  assert.match(graphOnly.at("registry-list").innerHTML, /resource:battery/);
  assert.doesNotMatch(graphOnly.at("registry-list").innerHTML, /unavailable/);
});

test("the projection page shows driver projections and graph relations, and the target picker the driver devices", async () => {
  const { shell, at, requests } = page();
  shell.renderVaillantB503ProjectionCard = async () => {};
  at("projection-device-select").value = "21";
  await shell.loadProjectionPreview(at("projection-list"));
  assert.match(at("projection-list").innerHTML, /Regulator.*addr=0x15 planes=1 \(Service\)/);
  assert.match(at("projection-list").innerHTML, /resource\.battery.*planes=1 \(energy\)/);
  assert.match(at("projection-device-select").innerHTML, /value="21".*value="resource:battery"/);
  assert.match(at("projection-uml-grid").innerHTML, /Service.*get_status/s);
  assert.match(shell._vaillantB503TargetOptions(), /value="21">Regulator \(0x15\)/);
  assert.doesNotMatch(shell._vaillantB503TargetOptions(), /battery/);
  at("projection-device-select").value = "resource:battery";
  await shell.loadAllProjectionPlanes();
  assert.match(at("projection-uml-grid").innerHTML, /energy.*evse\.relation\.asset_evse: resource:battery → resource:module/s);
  assert.ok(!requests.some((url) => url.includes("api/v1/projection")));
});

test("the projection of a resource leaves out the relations of other resources", async () => {
  const { shell, at } = page({ relations: [{ from: "resource:module", to: "resource:cell" }] });
  shell.renderVaillantB503ProjectionCard = async () => {};
  at("projection-device-select").value = "resource:battery";
  await shell.loadProjectionPreview(at("projection-list"));
  assert.match(at("projection-uml-grid").innerHTML, /resource:battery → resource:module/);
  assert.doesNotMatch(at("projection-uml-grid").innerHTML, /resource:cell/);
});

test("the adapter page shows every row that the driver has a value for", async () => {
  const { shell, at, requests } = page();
  await shell.refreshAdapterInfo();
  const rows = `${at("adapter-identity-body").innerHTML}${at("adapter-telemetry-body").innerHTML}`;
  for (const label of ["Firmware Version", "Firmware Checksum", "Bootloader Version", "Bootloader Checksum", "Hardware ID",
    "Hardware Config", "Connection Type", "Jumper Flags", "INFO Supported", "Version Response Length", "Temperature",
    "Supply Voltage", "Bus Voltage Max", "Bus Voltage Min", "Reset Cause", "Restart Count", "WiFi RSSI"]) {
    assert.match(rows, new RegExp(label), label);
  }
  for (const [label, value] of [["Features", "0x01"], ["Jumpers", "0xab"], ["Reset Cause Code", "0x00"]]) {
    assert.match(rows, new RegExp(`${label}</strong></td><td>${value}<`), label);
  }
  assert.match(at("adapter-refresh-status").textContent, /identity: .*telemetry: /);
  assert.ok(!requests.some((url) => url.includes("semantic/snapshot")));
  const none = page({ attributes: {} });
  await none.shell.refreshAdapterInfo();
  assert.match(none.at("adapter-identity-body").innerHTML, /Adapter info not available/);
});

test("the served adapter page reads every hosted adapter and shows each available record", async () => {
  const reads = [];
  const local = "query.adapter_hardware_info";
  const records = [null, adapter, { firmware_version: "third-firmware", supply_voltage_mv: 5200 }];
  const keys = records.map((_, i) => ({ namespace: "fixture", instance: `adapter-${i}`, node: `node-${i}`, local }));
  const driver = { fetch: async (url, init) => {
    const { query, variables } = JSON.parse(init.body);
    const reply = (data) => ({ ok: true, json: async () => ({ data }) });
    if (query.startsWith("query NativeInstances")) {
      return reply({ tree_list: { entries: keys.map((key) => ({ node: { descriptor: { ref: key.node } } })) } });
    }
    if (query.startsWith("query NativeMethods")) {
      return reply(Object.fromEntries(keys.map((key, i) => [`n${i}`, { entries: [{ attribute: { descriptor: { key } } }] }])));
    }
    const i = keys.findIndex((key) => key.instance === variables.key.instance);
    reads.push(i);
    const encoded = Buffer.from(JSON.stringify(records[i])).toString("base64");
    return reply({ fixture_read: { value: { status: "OK", encoded } } });
  } };
  const { shell, at } = page({ driver, bundle: servedSource });
  await shell.refreshAdapterInfo();
  assert.deepEqual(reads, [0, 1, 2]);
  assert.match(at("adapter-identity-body").innerHTML, /adapter-1.*0x31.*adapter-2.*third-firmware/s);
  assert.match(at("adapter-telemetry-body").innerHTML, /adapter-1.*4900 mV.*adapter-2.*5200 mV/s);
});

// Two driver instances that list a device at the same address. Only the first
// serves the method that the error page calls.
function sameAddressPage({ failing } = {}) {
  const key = (namespace, local) => ({ namespace, instance: "one", node: `${namespace}/node`, local });
  const member = (namespace, local) => ({ descriptor: { withdrawn: false, key: key(namespace, local) } });
  const listed = (name) => [{ address: 21, device_id: name, display_name: name,
    projections: [{ plane: `Plane${name}`, nodes: [{ id: "a", path: `/p/method@read_${name}` }], edges: [{ id: "e", from: "a", to: "a" }] }] }];
  const served = { first: listed("First"), other: listed("Other") };
  const driver = { fetch: async (url, init) => {
    const { query, variables } = JSON.parse(init.body);
    const reply = (data) => ({ ok: true, status: 200, json: async () => ({ data }) });
    if (query.startsWith("query NativeInstances")) {
      return reply({ tree_list: { entries: Object.keys(served).map((name) => ({ node: { descriptor: { ref: `/${name}` } } })) } });
    }
    if (query.startsWith("query NativeMethods")) {
      return reply({
        n0: { entries: [{ attribute: member("first", "query.devices") }, { method: member("first", targetMethod) }] },
        n1: { entries: [{ attribute: member("other", "query.devices") }] },
      });
    }
    const { namespace } = variables.key;
    if (namespace === failing) return reply({ [`${namespace}_read`]: { value: { status: "UNAVAILABLE" } } });
    const encoded = Buffer.from(JSON.stringify(served[namespace])).toString("base64");
    return reply({ [`${namespace}_read`]: { value: { status: "OK", encoded } } });
  } };
  return page({ driver });
}

test("two drivers with one address keep their own projections and only the served one is a target", async () => {
  const { shell, at } = sameAddressPage();
  const cards = [];
  shell.renderVaillantB503ProjectionCard = async (grid, address) => { cards.push(address); };
  await shell.loadProjectionPreview(at("projection-list"));
  const values = [...at("projection-device-select").innerHTML.matchAll(/value="([^"]+\/21)"/g)].map((match) => match[1]);
  assert.deepEqual(values, ["first/one/21", "other/one/21"]);
  at("projection-device-select").value = values[1];
  cards.length = 0;
  await shell.loadAllProjectionPlanes();
  assert.match(at("projection-uml-grid").innerHTML, /PlaneOther.*read_Other/s);
  assert.doesNotMatch(at("projection-uml-grid").innerHTML, /PlaneFirst/);
  assert.deepEqual(cards, []);
  at("projection-device-select").value = values[0];
  await shell.loadAllProjectionPlanes();
  assert.match(at("projection-uml-grid").innerHTML, /PlaneFirst/);
  assert.deepEqual(cards, [21]);
  const options = shell._vaillantB503TargetOptions();
  assert.match(options, />First \(0x15\)/);
  assert.doesNotMatch(options, /Other/);
});

for (const [identityField, replacement] of Object.entries({ namespace: "second", instance: "two" })) {
  for (const { target, listed } of [{ target: 21, listed: true }, { target: null, listed: true }, { target: null, listed: false }]) {
    test(`history stays with its driver when ${identityField} changes at target ${target ?? "default"} (${listed ? "listed" : "no listed devices"})`, async () => {
      let owner = { namespace: "first", instance: "one", node: "fixture-node" };
      const historyMethod = "vaillant_errors_history";
      const record = (index, code) => ({ index, first_active_error: code, slots: [code] });
      const failure = { index: 1, code: "UPSTREAM_RPC_FAILED", message: "fixture partial read" };
      let history = () => ({ records: [record(0, 101), record(1, 102)] });
      const calls = [];
      const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64");
      const reply = (data) => ({ ok: true, status: 200, json: async () => ({ data }) });
      const member = (local) => ({ descriptor: { key: { ...owner, local } } });
      const driver = { fetch: async (_url, init) => {
        const { query, variables } = JSON.parse(init.body);
        if (query.startsWith("query NativeInstances")) {
          return reply({ tree_list: { entries: [{ node: { descriptor: { ref: "/fixture-node" } } }] } });
        }
        if (query.startsWith("query NativeMethods")) {
          return reply({ n0: { entries: [
            { attribute: member("query.devices") }, { method: member(targetMethod) }, { method: member(historyMethod) },
          ] } });
        }
        const { local, ...source } = variables.key;
        assert.deepEqual(source, owner);
        if (local === "query.devices") {
          return reply({ [`${owner.namespace}_read`]: { value: { status: "OK", encoded: encode(listed ? devices : []) } } });
        }
        const args = JSON.parse(Buffer.from(variables.input, "base64").toString("utf8"));
        const value = local === targetMethod ? { vaillant_b503: { reason: "AVAILABLE" } }
          : await history(args.target_address);
        return reply({ [`${source.namespace}_call`]: { native: encode(value) } });
      } };
      const { shell, at } = page({ driver });
      shell.loadAllProjectionPlanes = async () => {};
      shell.projectionDevices = (await shell._readDriverDevices()).devices;
      const select = async (address) => {
        await shell.refreshVaillantB503Capability(shell._beginTargetQualification(address));
        assert.equal(shell._vaillantB503CapabilityReason, "AVAILABLE");
      };
      const body = at("vaillant-b503-history-body");
      await select(target);
      await shell.refreshVaillantErrorsHistory();
      assert.match(body.innerHTML, /<td>102<\/td>/);

      let releaseLate;
      let startedLate;
      const lateStarted = new Promise((resolve) => { startedLate = resolve; });
      history = (address) => {
        calls.push(address);
        startedLate();
        return new Promise((resolve) => { releaseLate = resolve; });
      };
      const late = shell.refreshVaillantErrorsHistory();
      await lateStarted;

      owner = { ...owner, [identityField]: replacement };
      await shell._readDriverDevices();
      if (listed) {
        assert.equal(shell._vaillantB503CapabilityReason, "TARGET_CHANGED");
        await select(target);
      } else {
        // Without picker entries to replace, discovery leaves the target epoch
        // alone. A late reply still needs to match the currently admitted source.
        const epoch = shell._vaillantB503Epoch;
        await shell.refreshVaillantB503Capability();
        assert.equal(shell._vaillantB503Epoch, epoch);
        assert.equal(shell._vaillantB503CapabilityReason, "AVAILABLE");
      }
      history = (address) => {
        calls.push(address);
        throw new Error("fixture failed read");
      };
      await shell.refreshVaillantErrorsHistory();
      assert.match(body.innerHTML, /No history records.*History unavailable/s);
      assert.doesNotMatch(body.innerHTML, /<td>10[12]<\/td>/);

      history = () => ({ records: [record(0, 201)], failure });
      await shell.refreshVaillantErrorsHistory();
      assert.match(body.innerHTML, /<td>201<\/td>.*fixture partial read/s);
      assert.doesNotMatch(body.innerHTML, /<td>10[12]<\/td>/);
      releaseLate({ records: [record(0, 109)] });
      await late;
      assert.match(body.innerHTML, /<td>201<\/td>/);
      assert.doesNotMatch(body.innerHTML, /<td>109<\/td>/);

      history = () => ({ records: [record(0, 202), record(1, 203)] });
      await shell.refreshVaillantErrorsHistory();
      history = () => ({ records: [record(0, 204)], failure });
      const otherTarget = target === null ? 21 : null;
      await select(otherTarget);
      await shell.refreshVaillantErrorsHistory();
      assert.doesNotMatch(body.innerHTML, /<td>203<\/td>/);
      await select(target);
      await shell.refreshVaillantErrorsHistory();
      assert.match(body.innerHTML, /<td>204<\/td>.*<td>203<\/td>/s);
      history = () => { throw new Error("fixture failed read"); };
      await shell.refreshVaillantErrorsHistory();
      assert.match(body.innerHTML, /<td>204<\/td>.*<td>203<\/td>.*History unavailable/s);
      assert.deepEqual(calls, [target, target]);
    });
  }
}

// The tools render what the handler serves from the one read of both drivers.
const items = [
  { layer: "registry", title: "Maker REG", subtitle: "addr=0x15" },
  { layer: "semantic", title: "storage.measurement.state_of_charge", subtitle: "resource.battery source=protocol.second" },
];
const event = { layer: "composite", correlation_id: "snap-1", at: "2030-01-01T00:00:00Z", payload: { registry: { device_count: 2 } } };

test("search, stream, timeline and provenance show both drivers", async () => {
  const { shell, at, streams } = page({ routes: {
    "api/v1/search": { items },
    "api/v1/timeline/events": { items: [event] },
    "api/v1/provenance/events": { items: [{ correlation_id: "snap-1", source: "poll:composite", payload_keys: ["registry", "semantic"] }] },
  } });
  await shell.runSearch("re");
  assert.match(at("search-list").innerHTML, /Maker REG.*state_of_charge.*source=protocol\.second/);
  await shell.refreshTimeline();
  assert.match(at("timeline-list").innerHTML, /composite.*snap-1.*device_count/s);
  await shell.refreshProvenance();
  assert.match(at("provenance-list").innerHTML, /keys=registry,semantic/);
  shell.startStream();
  let reloads = 0;
  shell.loadRegistryPreview = () => { reloads += 1; };
  shell.scheduleTimelineRefresh = shell.scheduleProvenanceRefresh = () => {};
  shell.refreshBusObservability = shell.refreshSnapshots = () => {};
  streams[0].listeners.update({ data: JSON.stringify(event) });
  assert.match(at("stream-status").textContent, /Stream live: layer=composite/);
  assert.equal(reloads, 1);
});

test("the connected stream shows installation loss and refreshes the same count on recovery", () => {
  const { shell, at, streams } = page({ bundle: servedSource });
  let reloads = 0;
  shell.loadRegistryPreview = () => { reloads += 1; };
  shell.scheduleTimelineRefresh = shell.scheduleProvenanceRefresh = () => {};
  shell.refreshBusObservability = shell.refreshSnapshots = () => {};
  shell.startStream();
  const [stream] = streams;
  const status = at("stream-status");
  const receive = (name, payload) => stream.listeners[name]?.({ data: JSON.stringify(payload) });
  receive("update", event);
  assert.match(status.textContent, /Stream live/);
  assert.equal(reloads, 1);
  receive("installation", { status: "unavailable" });
  assert.match(status.textContent, /Installation unavailable/);
  assert.equal(reloads, 1);
  assert.equal(stream.listeners.message, undefined, "SSE comments do not dispatch an update");
  receive("update", event);
  assert.match(status.textContent, /Stream live/);
  assert.equal(reloads, 2);
  receive("update", event);
  assert.equal(reloads, 2);
  assert.equal(streams.length, 1);
});

test("snapshot, comparison, session and issue report show what the handler serves", async () => {
  const state = { search_query: "re", snapshot_from_id: "snap-1", snapshot_to_id: "snap-2" };
  const { shell, at } = page({ routes: {
    "api/v1/snapshots/capture": { snapshot: { id: "snap-2" } },
    "api/v1/snapshots/diff": { items: [{ path: "$.semantic.resources.resource:battery", change: "added", to: "1" }] },
    "api/v1/snapshots": { items: [{ id: "snap-2", label: "both" }] },
    "api/v1/sessions/save": { session: { id: "session-1" } },
    "api/v1/sessions/load": { session: { state } },
    "api/v1/sessions": { items: [{ id: "session-1", name: "both" }] },
    "api/v1/issues/draft": { markdown: "registry_devices: REG resource:battery" },
    "api/v1/issues/export": { evidence: { registry_devices: [{ device_id: "REG" }, { resource_id: "resource:battery" }] } },
  } });
  await shell.captureSnapshot();
  assert.match(at("snapshots-list").innerHTML, /snap-2.*both/);
  await shell.runSnapshotDiff();
  assert.match(at("snapshot-diff-list").innerHTML, /added.*resource:battery/);
  await shell.saveSession();
  assert.match(at("sessions-list").innerHTML, /session-1.*both/);
  at("session-load-id").value = "session-1";
  shell.runSnapshotDiff = () => {};
  shell.scheduleSearch = () => {};
  await shell.loadSession();
  assert.equal(at("snapshot-diff-to").value, "snap-2");
  await shell.generateIssueDraft();
  assert.match(at("issue-preview").textContent, /REG resource:battery/);
  await shell.generateIssueExport();
  assert.match(at("issue-preview").textContent, /"resource_id": "resource:battery"/);
});

test("a driver whose device list cannot be read is named on the device and projection pages", async () => {
  const { shell, at } = sameAddressPage({ failing: "other" });
  shell.renderVaillantB503ProjectionCard = async () => {};
  await shell.loadRegistryPreview(at("registry-list"));
  await shell.loadProjectionPreview(at("projection-list"));
  for (const role of ["registry-list", "projection-list"]) {
    assert.match(at(role).innerHTML, /First.*Driver device list unavailable: other\/one\./s, role);
  }
});

test("a plane without named members shows its edges", async () => {
  const projections = [{ plane: "Power", nodes: [{ id: "inverter" }, { id: "meter" }], edges: [{ id: "e", from: "inverter", to: "meter" }] }];
  const { shell, at } = page({ attributes: { "query.devices": [{ address: 7, device_id: "INV", projections }] } });
  shell.renderVaillantB503ProjectionCard = async () => {};
  at("projection-device-select").value = "7";
  await shell.loadProjectionPreview(at("projection-list"));
  assert.match(at("projection-uml-grid").innerHTML, /Power.*inverter → meter/s);
});

test("a partial graph read is named on the device and projection pages", async () => {
  for (const omitted of [{ completeness: "partial" }, { not_included: [{ asset_id: "asset:gone" }] }, { excluded: [{ asset_id: "asset:gone" }] }]) {
    const given = page({ attributes: {} });
    const shell = given.shell;
    const { fetch } = given;
    const reply = { cut_id: "cut", resources: [], ...omitted };
    given.sandbox.fetch = async (url, init) => init?.body?.includes("semantic_resources")
      ? { ok: true, status: 200, json: async () => ({ data: { semantic_resources: JSON.stringify(reply) } }) }
      : fetch(url, init);
    await shell.loadRegistryPreview(given.at("registry-list"));
    await shell.loadProjectionPreview(given.at("projection-list"));
    for (const role of ["registry-list", "projection-list"]) {
      assert.match(given.at(role).innerHTML, /Partial — some shared graph resources are not shown/, role);
      assert.doesNotMatch(given.at(role).innerHTML, /No devices discovered/, role);
    }
  }
});

test("two devices of one driver instance at one address keep their own projections", async () => {
  const listed = ["First", "Second"].map((name) => ({ driver: "d", address: 9, device_id: name,
    projections: [{ plane: `Plane${name}`, nodes: [{ id: "a" }, { id: "b" }], edges: [{ id: "e", from: "a", to: "b" }] }] }));
  const { shell, at } = page({ attributes: { "query.devices": listed } });
  shell.renderVaillantB503ProjectionCard = async () => {};
  await shell.loadProjectionPreview(at("projection-list"));
  const values = [...at("projection-device-select").innerHTML.matchAll(/value="([^"]*)"/g)].map((match) => match[1]).filter((value) => value.includes("/9/"));
  assert.equal(new Set(values).size, 2, at("projection-device-select").innerHTML);
  at("projection-device-select").value = values[1];
  await shell.loadAllProjectionPlanes();
  assert.match(at("projection-uml-grid").innerHTML, /PlaneSecond/);
  assert.doesNotMatch(at("projection-uml-grid").innerHTML, /PlaneFirst/);
});

test("the error page stays with the driver instance that checked the target", async () => {
  const listed = new Set(["b"]);
  const sent = [];
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64");
  const member = (namespace, local) => ({ descriptor: { withdrawn: false, key: { namespace, instance: "one", node: `${namespace}/node`, local } } });
  const driver = { fetch: async (url, init) => {
    const { query, variables } = JSON.parse(init.body);
    const reply = (data) => ({ ok: true, status: 200, json: async () => ({ data }) });
    const names = [...listed].sort();
    if (query.startsWith("query NativeInstances")) {
      return reply({ tree_list: { entries: names.map((name) => ({ node: { descriptor: { ref: `/${name}` } } })) } });
    }
    if (query.startsWith("query NativeMethods")) {
      return reply(Object.fromEntries(names.map((name, i) => [`n${i}`, { entries: [
        { attribute: member(name, "query.devices") },
        { method: member(name, targetMethod) },
        { method: member(name, "other_read") },
      ] }])));
    }
    const { namespace, local } = variables.key;
    if (query.startsWith("query NativeRead")) {
      return reply({ [`${namespace}_read`]: { value: { status: "OK", encoded: encode([{ address: 21 }]) } } });
    }
    sent.push(`${namespace}/${local}`);
    return reply({ [`${namespace}_call`]: { native: encode({}), error: null } });
  } };
  const { shell, sandbox } = page({ driver });
  const qualify = Object.getOwnPropertyNames(sandbox.Shell.prototype).find((name) => /^refresh\w+Capability$/.test(name));
  const render = qualify.replace(/^refresh(\w+)Capability$/, "render$1Pane");
  shell[render] = () => {};
  await shell._readDriverDevices();
  await shell[qualify]();
  listed.add("a");
  await shell._readDriverDevices();
  await shell._callNativeMethod("other_read", { target_address: 21 });
  assert.deepEqual(sent, [`b/${targetMethod}`, "b/other_read"]);

  listed.delete("b");
  await shell._readDriverDevices();
  const refused = await shell._callNativeMethod("other_read", { target_address: 21 });
  assert.match(refused.errors[0].message, /Select the target again/);
  assert.equal(sent.length, 2);
  await shell[qualify]();
  await shell._callNativeMethod("other_read", { target_address: 21 });
  assert.deepEqual(sent.slice(2), [`a/${targetMethod}`, "a/other_read"]);
});

// Two driver instances that serve one session method each. The one that checked
// the target first issues the token.
test("a session stays with the driver instance that issued its token", async () => {
  const listed = new Set(["a"]);
  const sent = [];
  const monitor = source.match(/_callNativeMethod\("(\w+_live_monitor)", args\)/)[1];
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64");
  const member = (namespace, local) => ({ descriptor: { withdrawn: false, key: { namespace, instance: "one", node: `${namespace}/node`, local } } });
  const driver = { fetch: async (url, init) => {
    const { query, variables } = JSON.parse(init.body);
    const reply = (data) => ({ ok: true, status: 200, json: async () => ({ data }) });
    const names = [...listed].sort();
    if (query.startsWith("query NativeInstances")) {
      return reply({ tree_list: { entries: names.map((name) => ({ node: { descriptor: { ref: `/${name}` } } })) } });
    }
    if (query.startsWith("query NativeMethods")) {
      return reply(Object.fromEntries(names.map((name, i) => [`n${i}`, { entries: [
        { attribute: member(name, "query.devices") },
        ...[targetMethod, monitor, `${monitor}_session`].map((local) => ({ method: member(name, local) })),
      ] }])));
    }
    const { namespace, local } = variables.key;
    if (query.startsWith("query NativeRead")) {
      return reply({ [`${namespace}_read`]: { value: { status: "OK", encoded: encode([{ address: 21 }]) } } });
    }
    const args = JSON.parse(Buffer.from(variables.input, "base64").toString("utf8"));
    const call = local === targetMethod ? "check" : local === monitor ? args.action : "status";
    sent.push(`${namespace}/${call}`);
    const native = { check: {}, status: { state: "Active", owned: true }, enable: { issuer_token: `token-${namespace}` },
      read: { raw_hex: "aa" }, disable: { disabled: true } }[call];
    return reply({ [`${namespace}_call`]: { native: encode(native), error: null } });
  } };
  const { shell, sandbox } = page({ driver });
  const method = (pattern) => Object.getOwnPropertyNames(sandbox.Shell.prototype).find((name) => pattern.test(name));
  const qualify = method(/^refresh\w+Capability$/);
  shell[qualify.replace(/^refresh(\w+)Capability$/, "render$1Pane")] = () => {};
  const invoke = method(/^invoke\w+LiveMonitor$/);
  shell[source.match(/this\.(_\w+TargetAddress)\b/)[1]] = 21;
  await shell[qualify]();
  await shell[invoke]("enable");
  assert.ok(sent.includes("a/enable"), String(sent));

  // Another instance takes over the check of the target.
  listed.delete("a");
  listed.add("b");
  await shell._readDriverDevices();
  await shell[qualify]();
  assert.equal(sent.at(-1), "b/check");

  // While the issuer is not listed, its token goes nowhere.
  sent.length = 0;
  await shell[method(/^handle\w+NavAway$/)]();
  assert.deepEqual(sent, []);

  listed.add("a");
  await shell._readDriverDevices();
  await shell[method(/^refresh\w+LiveMonitorSession$/)]();
  await shell[invoke]("read");
  assert.ok(sent.includes("a/status") && sent.includes("a/read"), String(sent));
  assert.ok(!sent.some((call) => call === "b/status" || call === "b/read"), String(sent));
  sent.length = 0;
  await shell[method(/^handle\w+NavAway$/)]();
  assert.equal(sent[0], "a/disable", String(sent));
  assert.ok(!sent.includes("b/disable"), String(sent));
});

// One driver instance is replaced by another that lists a device at the same
// address, after the error page has checked a target of the first.
async function reusedAddressPage(bundle = source) {
  const listed = new Set(["a"]);
  const sent = [];
  const failing = new Set();
  let pending;
  const monitor = source.match(/_callNativeMethod\("(\w+_live_monitor)", args\)/)[1];
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64");
  const member = (namespace, local) => ({ descriptor: { withdrawn: false, key: { namespace, instance: "one", node: `${namespace}/node`, local } } });
  const driver = { fetch: async (url, init) => {
    const { query, variables } = JSON.parse(init.body);
    const reply = (data) => ({ ok: true, status: 200, json: async () => ({ data }) });
    const names = [...listed];
    if (query.startsWith("query NativeInstances")) {
      return reply({ tree_list: { entries: names.map((name) => ({ node: { descriptor: { ref: `/${name}` } } })) } });
    }
    if (query.startsWith("query NativeMethods")) {
      return reply(Object.fromEntries(names.map((name, i) => [`n${i}`, { entries: [
        { attribute: member(name, "query.devices") },
        ...[targetMethod, monitor, `${monitor}_session`].map((local) => ({ method: member(name, local) })),
      ] }])));
    }
    const { namespace, local } = variables.key;
    if (query.startsWith("query NativeRead")) {
      if (failing.has(namespace)) return reply({ [`${namespace}_read`]: { value: { status: "UNAVAILABLE" } } });
      return reply({ [`${namespace}_read`]: { value: { status: "OK", encoded: encode([{ address: 21, display_name: `Device-${namespace}` }]) } } });
    }
    sent.push(`${namespace}/${local}`);
    if (local === targetMethod && pending) await pending;
    return reply({ [`${namespace}_call`]: { native: encode(local === targetMethod ? { [capabilityField]: { reason: "AVAILABLE" } } : {}), error: null } });
  } };
  const opened = page({ driver, bundle });
  const { shell, sandbox, at } = opened;
  const method = (pattern) => Object.getOwnPropertyNames(sandbox.Shell.prototype).find((name) => pattern.test(name));
  const qualify = method(/^refresh\w+Capability$/);
  const target = source.match(/this\.(_\w+TargetAddress)\b/)[1];
  shell[method(/^render\w+ProjectionCard$/)] = async () => {};
  await shell.loadProjectionPreview(at("projection-list"));
  shell[target] = 21;
  await shell[qualify]();
  assert.deepEqual(sent, [`a/${targetMethod}`]);
  listed.delete("a");
  listed.add("b");
  sent.length = 0;
  const picker = () => shell[method(/^_\w+TargetOptions$/)]();
  const enable = () => shell[method(/^invoke\w+LiveMonitor$/)]("enable");
  const targetRole = source.match(/data-role="(\w+-\w+-target)"/)[1];
  const select = async (value) => {
    at(targetRole).value = value;
    await shell[method(/^change\w+Target$/)]();
  };
  return { ...opened, sent, monitor, target, targetRole, picker, enable, select, listed, failing,
    deferQualification: (promise) => { pending = promise; },
    qualify: () => shell[qualify]() };
}

test("a registry refresh that finds another driver at the same address drops the selected target", async () => {
  const { shell, at, sent, monitor, target, picker, enable, select } = await reusedAddressPage();
  await shell.loadRegistryPreview(at("registry-list"));
  assert.equal(shell[target], null);
  assert.match(picker(), /Device-b \(0x15\)/);
  assert.doesNotMatch(picker(), /Device-a|selected>Device/);
  await enable();
  assert.deepEqual(sent, []);
  await select("21");
  await enable();
  assert.deepEqual(sent.slice(0, 2), [`b/${targetMethod}`, `b/${monitor}`]);
});

test("a check or an enable does not reach another driver while the picker shows the first", async () => {
  for (const action of ["qualify", "enable"]) {
    const fixture = await reusedAddressPage();
    const { shell, sent, target, picker } = fixture;
    // A failed call has the drivers listed again.
    shell._nativeMethodKeys = undefined;
    await fixture[action]();
    assert.deepEqual(sent.filter((call) => call !== `b/${fixture.monitor}_session`), [], action);
    assert.equal(shell[target], null, action);
    assert.match(picker(), /Device-b \(0x15\)/, action);
    assert.doesNotMatch(picker(), /Device-a/, action);
  }
});

test("the served target picker requires reselection after its device list fails", async () => {
  for (const partial of [false, true]) {
    const { shell, at, sent, monitor, target, targetRole, picker, enable, select, qualify, listed, failing, deferQualification } =
      await reusedAddressPage(servedSource);
    let resolve;
    deferQualification(new Promise((done) => { resolve = done; }));
    listed.delete("b");
    listed.add("a");
    const pending = qualify();
    await Promise.resolve();
    assert.deepEqual(sent, [`a/${targetMethod}`]);
    listed.delete("a");
    listed.add("b");
    if (partial) listed.add("other");
    failing.add("b");
    await shell.loadProjectionPreview(at("projection-list"));
    resolve();
    await pending;
    assert.equal(shell[target], null);
    assert.match(picker(), /Select a target/);
    assert.doesNotMatch(picker(), /Previously selected|Device-a|Device-other/);
    const pane = at(targetRole.replace(/target$/, "body"));
    assert.doesNotMatch(pane.innerHTML, /state-available/);
    await qualify();
    await enable();
    failing.clear();
    await shell.loadProjectionPreview(at("projection-list"));
    assert.match(picker(), /Device-b \(0x15\)/);
    await qualify();
    await enable();
    assert.deepEqual(sent, [`a/${targetMethod}`]);
    await select("21");
    await enable();
    assert.deepEqual(sent.filter((call) => call !== `b/${monitor}_session`),
      [`a/${targetMethod}`, `b/${targetMethod}`, `b/${monitor}`]);
  }
});
