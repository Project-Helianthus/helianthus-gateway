import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import vm from "node:vm";
import test from "node:test";

import { driverNamespace, nativeGlobals } from "./driver-namespace-fixture.mjs";

function createDeferredResponse(payload) {
  let resolve;
  const promise = new Promise((res) => {
    resolve = res;
  });
  return {
    promise,
    resolve() {
      resolve({
        ok: true,
        status: 200,
        json: async () => payload,
      });
    },
  };
}

function flush() {
  return new Promise((resolve) => setImmediate(resolve));
}

function createPortalShellHarness({ source, sourcePath, elements, fetchImpl }) {
  const intervalCalls = [];
  const clearedIntervals = [];
  const fetchRequests = [];
  const fetchSignals = [];

  class FakeHTMLElement {
    constructor() {
      this._isConnected = true;
    }

    get isConnected() {
      return this._isConnected !== false;
    }
  }

  const sandbox = {
    console: {
      error() {},
      log() {},
      warn() {},
    },
    document: {
      documentElement: {
        setAttribute() {},
      },
    },
    customElements: {
      define() {},
    },
    HTMLElement: FakeHTMLElement,
    localStorage: {
      getItem() {
        return null;
      },
      setItem() {},
    },
    setInterval(callback, delay) {
      const handle = { callback, delay, id: intervalCalls.length + 1 };
      intervalCalls.push(handle);
      return handle;
    },
    clearInterval(handle) {
      clearedIntervals.push(handle);
    },
    setTimeout,
    clearTimeout,
    AbortController,
    URLSearchParams,
    ...nativeGlobals,
  };

  const eventSources = [];
  sandbox.EventSource = class {
    constructor(url) {
      this.url = url;
      this.readyState = 0;
      this.closed = false;
      this.listeners = new Map();
      eventSources.push(this);
    }

    addEventListener(name, listener) {
      this.listeners.set(name, listener);
    }

    close() {
      this.closed = true;
    }

    emit(name, message) {
      this.listeners.get(name)?.(message);
    }
  };

  sandbox.fetch = (url, requestInit) => {
    fetchRequests.push(url);
    fetchSignals.push(requestInit?.signal ?? null);
    return fetchImpl(url, requestInit);
  };
  sandbox.globalThis = sandbox;

  vm.createContext(sandbox);
  vm.runInContext(`${source}\n;globalThis.__PortalShell = PortalShell;`, sandbox, {
    filename: pathToFileURL(sourcePath).href,
  });

  const PortalShell = sandbox.__PortalShell;
  const shell = new PortalShell();
  shell._isConnected = true;
  shell.render = () => {};
  shell.bindEvents = () => {};
  shell.querySelector = (selector) => elements.get(selector) || null;
  shell.querySelectorAll = () => [];

  return {
    shell,
    intervalCalls,
    clearedIntervals,
    fetchRequests,
    fetchSignals,
    eventSources,
  };
}

test("PortalShell ignores stale bootstrap completions when arming bus observability polling", async () => {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const sourcePath = path.resolve(here, "../src/app.js");
  const source = await readFile(sourcePath, "utf8");

  const firstHealth = createDeferredResponse({ status: "ok" });
  const firstBootstrap = createDeferredResponse({
    capabilities: { bus_observability: true },
    endpoints: { graphql: "/graphql" },
  });
  const firstBusObservability = createDeferredResponse({ status: {} });
  const secondHealth = createDeferredResponse({ status: "ok" });
  const secondBootstrap = createDeferredResponse({
    capabilities: { bus_observability: true },
    endpoints: { graphql: "/graphql" },
  });
  const secondBusObservability = createDeferredResponse({ status: {} });
  const fetchQueue = [
    firstHealth.promise,
    firstBootstrap.promise,
    firstBusObservability.promise,
    secondHealth.promise,
    secondBootstrap.promise,
    secondBusObservability.promise,
  ];

  const elements = new Map([
    ["[data-role=\"status\"]", { textContent: "" }],
    ["[data-role=\"meta\"]", { textContent: "" }],
    ["[data-role=\"bus-banner\"]", { className: "", textContent: "" }],
    ["[data-role=\"bus-observability\"]", { innerHTML: "" }],
  ]);

  const {
    shell,
    intervalCalls,
    clearedIntervals,
    fetchRequests,
    fetchSignals,
  } = createPortalShellHarness({
    source,
    sourcePath,
    elements,
    fetchImpl() {
      const next = fetchQueue.shift();
      if (!next) {
        throw new Error("unexpected fetch");
      }
      return next;
    },
  });

  shell.connectedCallback();
  firstHealth.resolve();
  firstBootstrap.resolve();
  await flush();
  shell._isConnected = false;
  shell.disconnectedCallback();
  assert.equal(fetchSignals[0]?.aborted, true, "first bootstrap health request should abort on detach");
  assert.equal(fetchSignals[1]?.aborted, true, "first bootstrap bootstrap request should abort on detach");

  shell._isConnected = true;
  shell.connectedCallback();

  secondHealth.resolve();
  secondBootstrap.resolve();
  secondBusObservability.resolve();
  await flush();
  await flush();

  assert.equal(fetchSignals[3]?.aborted, false, "reconnect should use a fresh health signal");
  assert.equal(fetchSignals[4]?.aborted, false, "reconnect should use a fresh bootstrap signal");

  const liveHandle = shell.busObservabilityInterval;
  assert.ok(liveHandle, "expected live bus observability interval after reconnect");
  assert.equal(intervalCalls.length, 1, "expected one bus observability interval after reconnect");
  assert.equal(liveHandle.delay, 3000, "bus observability interval should use the 3s poll cadence");

  firstBusObservability.resolve();
  await flush();
  await flush();

  assert.equal(shell.busObservabilityInterval, liveHandle, "stale bootstrap completion must not replace the live bus interval");
  assert.equal(intervalCalls.length, 1, "stale bootstrap completion must not arm a second bus interval");
  assert.equal(clearedIntervals.length, 0, "stale bootstrap completion must not clear the live bus interval");
  assert.deepEqual(fetchRequests, [
    "api/v1/health",
    "api/v1/bootstrap",
    "api/v1/bus/observability",
    "api/v1/health",
    "api/v1/bootstrap",
    "api/v1/bus/observability",
  ]);
});

test("PortalShell renders the gateway version in the topbar status", async () => {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const sourcePath = path.resolve(here, "../src/app.js");
  const source = await readFile(sourcePath, "utf8");

  const health = createDeferredResponse({ status: "ok", gateway_version: "0.6.32" });
  const bootstrap = createDeferredResponse({
    capabilities: {},
    endpoints: { graphql: "/graphql" },
  });
  const fetchQueue = [health.promise, bootstrap.promise];

  const elements = new Map([
    ["[data-role=\"status\"]", { textContent: "" }],
    ["[data-role=\"meta\"]", { textContent: "" }],
  ]);

  const { shell } = createPortalShellHarness({
    source,
    sourcePath,
    elements,
    fetchImpl() {
      const next = fetchQueue.shift();
      if (!next) {
        throw new Error("unexpected fetch");
      }
      return next;
    },
  });

  const status = shell.loadStatus();
  health.resolve();
  bootstrap.resolve();
  await status;

  assert.equal(elements.get("[data-role=\"status\"]").textContent, "Gateway ok (0.6.32)");
});

test("PortalShell renders unsupported adapter info with an unsupported label", async () => {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const sourcePath = path.resolve(here, "../src/app.js");
  const source = await readFile(sourcePath, "utf8");

  const snapshot = createDeferredResponse({
    adapter_info: {
      firmware_version: "0x31",
      info_supported: false,
      is_wifi: false,
      is_ethernet: false,
    },
  });

  const elements = new Map([
    ["[data-role=\"adapter-identity-body\"]", { innerHTML: "" }],
    ["[data-role=\"adapter-telemetry-body\"]", { innerHTML: "" }],
    ["[data-role=\"adapter-refresh-status\"]", { textContent: "" }],
  ]);

  const { shell } = createPortalShellHarness({
    source,
    sourcePath,
    elements,
    fetchImpl() {
      return snapshot.promise;
    },
  });

  const refresh = shell.refreshAdapterInfo();
  snapshot.resolve();
  await refresh;

  const identityBody = elements.get("[data-role=\"adapter-identity-body\"]");
  assert.ok(identityBody.innerHTML.includes("Unsupported/Unknown"), "unsupported adapter info should show an unsupported label");
  assert.ok(!identityBody.innerHTML.includes("Serial"), "unsupported adapter info must not be labeled as Serial");
});

test("PortalShell semantic refresh fails closed without shared-read bootstrap metadata", async () => {
  const sourcePath = fileURLToPath(new URL("../src/app.js", import.meta.url));
  const source = await readFile(sourcePath, "utf8");
  const list = { innerHTML: "" };
  const { shell, fetchRequests } = createPortalShellHarness({ source, sourcePath, elements: new Map(), fetchImpl() { throw new Error("unexpected legacy request"); } });
  const token = shell.beginBootstrapLifecycle();
  assert.equal(await shell.loadSemanticPreview(list, token, shell.bootstrapLifecycleAbort), false);
  assert.match(list.innerHTML, /unavailable/);
  assert.deepEqual(fetchRequests, []);
});

test("PortalShell reattachment rejects semantic Refresh until bootstrap succeeds", async () => {
  const sourcePath = fileURLToPath(new URL("../src/app.js", import.meta.url));
  const source = await readFile(sourcePath, "utf8");
  let failBootstrap = false;
  const { shell, fetchRequests } = createPortalShellHarness({ source, sourcePath, elements: new Map(), fetchImpl(url) {
    if (url === "api/v1/bootstrap" && failBootstrap) throw new Error("synthetic bootstrap failure");
    return Promise.resolve({ ok: true, json: async () => url === "api/v1/health" ? { status: "ok" } : {
      capabilities: {}, endpoints: { graphql: "/fixture/graphql", portal_catalog: "/fixture/catalog" },
      portal_read: { snapshot_operation: "semantic_snapshot", unavailable_operations: [] },
    } });
  } });
  shell.beginBootstrapLifecycle();
  await shell.loadStatus();
  assert.equal(shell._portalRead.snapshot_operation, "semantic_snapshot");
  shell.endBootstrapLifecycle();
  shell.beginBootstrapLifecycle();
  const list = { innerHTML: "<li>historical fixture</li>" };
  shell._semanticHasValid = true;
  failBootstrap = true;
  await shell.loadStatus();
  const before = fetchRequests.length;
  assert.equal(await shell.loadSemanticPreview(list), false);
  assert.equal(fetchRequests.length, before, "failed bootstrap must not authorize either shared read");
  assert.equal(list.innerHTML, "<li>historical fixture</li>");
  failBootstrap = false;
  await shell.loadStatus();
  assert.equal(shell._portalRead.snapshot_operation, "semantic_snapshot");
  await shell.loadSemanticPreview(list);
  assert.equal(fetchRequests.at(-1), "/fixture/catalog", "successful new bootstrap restores shared-read admission");
});

test("PortalShell contribution controls expose loading and error announcements", async () => {
  const source = await readFile(new URL("../src/app.js", import.meta.url), "utf8");
  const semantic = source.slice(source.indexOf('<section id="section-semantic"'), source.indexOf('<section id="section-bus"'));
  assert.match(semantic, /<button type="button" data-role="semantic-refresh">Refresh Contributions<\/button>/);
  assert.match(semantic, /data-role="semantic-notice" role="status" aria-live="polite" aria-atomic="true"/);
  assert.match(semantic, /data-role="semantic-list" role="status" aria-live="polite" aria-atomic="true" aria-busy="false"/);
});

// Synthetic admitted descriptors and shared reads exercise the production card path.
function createSemanticContributionFixture(resources) {
  const hash = (value) => createHash("sha256").update(value).digest("hex");
  const identity = { driver_id: "fixture.thermal", manifest_id: "portal.fixture", manifest_version: "1.0.0", digest: `sha256:${hash("descriptor")}` };
  const pack = { id: "helianthus.pack.thermal", version: "1.0.0" };
  const descriptor = { ...identity, descriptor_version: "helianthus.gateway.portal-descriptor/v1", groups: [], fields: [], views: [], diagnostics: [] };
  const catalog = {
    contract: "helianthus.gateway.portal-catalog/v1", catalog_revision: hash("revision"), catalog_digest: hash("catalog"), evaluation_instant: "synthetic-evaluation",
    domains: ["evse", "infrastructure", "pv", "storage", "thermal"].map((id) => ({ pack: { id: `helianthus.pack.${id}`, version: id === "storage" ? "1.1.0" : "1.0.0" }, source_state: "PRESENT" })),
    contributions: [identity], descriptors: [descriptor], resources: [], fields: [], actions: [], quarantines: [],
  };
  const assets = resources.map(({ id, fields }) => {
    const revisions = { semantic: "1", identity: "2", facts: "3", services: "4", capabilities: "5" };
    const binding = { binding_id: `binding:${id}`, source_epoch_id: "epoch:fixture", driver_generation: "1", asset_id: `asset:${id}`, state: "current" };
    const snapshot = { asset_id: binding.asset_id, snapshot_id: `snapshot:${id}`, revisions, bindings: [binding], facts: [] };
    const tuple = { snapshot_id: snapshot.snapshot_id, revisions };
    const asset = { asset_id: binding.asset_id, snapshot, evaluation: { ...tuple, evaluation_digest: "synthetic-evaluation", facts: [] }, projection: { ...tuple, dispositions: [] }, selections: [] };
    descriptor.groups.push({ id, order: descriptor.groups.length, resource_context: id, label: { default: id } });
    descriptor.views.push({ id, group: id, label: { default: id }, renderer: "summary", slot: "lens", lens: "fixture.lens", field_ids: [], diagnostic_ids: [], order: 0 });
    for (const [label, value, unavailable = false] of fields) {
      const fieldId = `${id}.${label}`;
      const key = { pack_id: pack.id, pack_version: pack.version, fact_id: fieldId, dimensions: [] };
      const candidate = { binding_id: binding.binding_id, source_epoch_id: binding.source_epoch_id, driver_generation: binding.driver_generation, candidate_id: `candidate:${fieldId}`, revision: "1", key, value, quality: { assertion: "native_observation", qualification: "qualified", promotion: "promoted", validity: "good", freshness: "fresh", availability: unavailable ? "unavailable" : "available", reasons: [] } };
      snapshot.facts.push({ key, candidates: [candidate], conflicts: [] });
      asset.evaluation.facts.push({ candidate_id: candidate.candidate_id, candidate_revision: candidate.revision, freshness: "fresh", effective_availability: candidate.quality.availability });
      asset.projection.dispositions.push({ kind: "fact", item_id: fieldId, outcome: "exact", source_keys: [key], loss: [] });
      descriptor.fields.push({ id: fieldId, group: id, label: { default: label }, ref: { pack, id: fieldId, version: "1.0.0" }, service_ref: { pack, id: "fixture.service", version: "1.0.0" }, capability_ref: { pack, id: "fixture.read", version: "1.0.0" }, order: descriptor.fields.length });
      descriptor.views.at(-1).field_ids.push(fieldId);
    }
    catalog.resources.push({ resource_id: id, domain: pack.id, service_id: "fixture.service", capability_id: "fixture.read", contribution_driver_id: identity.driver_id, contribution_manifest_id: identity.manifest_id, contribution_manifest_version: identity.manifest_version, state: "CURRENT", source: { asset_id: snapshot.asset_id, snapshot_id: snapshot.snapshot_id, revision: JSON.stringify(revisions), evaluation_digest: asset.evaluation.evaluation_digest, binding_id: binding.binding_id, source_epoch: binding.source_epoch_id, driver_generation: binding.driver_generation, snapshot: structuredClone(snapshot), evaluation: {}, projection: {}, selections: [] } });
    return asset;
  });
  return { catalog, assets };
}

async function renderSemanticContributionFixture(fixture) {
  const sourcePath = fileURLToPath(new URL("../src/app.js", import.meta.url));
  const source = await readFile(sourcePath, "utf8");
  const catalog = createDeferredResponse({ data: { portalCatalogV1: fixture.catalog } });
  const snapshot = createDeferredResponse({ data: { semantic_snapshot: { assets: fixture.assets } } });
  const semanticList = { innerHTML: "" };
  const { shell, fetchRequests } = createPortalShellHarness({
    source, sourcePath, elements: new Map(),
    fetchImpl(url) {
      if (url === "/fixture/catalog") return catalog.promise;
      if (url === "/fixture/graphql") return snapshot.promise;
      throw new Error(`unexpected endpoint: ${url}`);
    },
  });
  shell._portalCatalogEndpoint = "/fixture/catalog";
  shell._semanticGraphqlEndpoint = "/fixture/graphql";
  const token = shell.beginBootstrapLifecycle();
  shell._portalRead = { snapshot_operation: "semantic_snapshot", unavailable_operations: [] };
  const render = shell.loadSemanticPreview(semanticList, token, shell.bootstrapLifecycleAbort);
  catalog.resolve();
  snapshot.resolve();
  assert.equal(await render, true);
  assert.deepEqual(fetchRequests, ["/fixture/catalog", "/fixture/graphql"]);
  return semanticList.innerHTML;
}

test("PortalShell renders promoted false and zero values distinctly from unavailable", async () => {
  const zero = { kind: "quantity", quantity: { number: { coefficient: "0", exponent10: 0 }, unit: "unit.degree_celsius" } };
  const off = { kind: "boolean", boolean: false };
  const auto = { kind: "text", text: "auto" };
  const empty = { kind: "text", text: "" };
  const fixture = createSemanticContributionFixture([
    { id: "Kitchen", fields: [["current", zero], ["target", zero], ["mode_changeable", off], ["mode", auto]] },
    { id: "DHW", fields: [["current", zero], ["target", zero], ["mode_changeable", off], ["overrun", off], ["mode", auto]] },
    { id: "System", fields: [["outdoor", zero], ["brand", empty], ["vendor", empty]] },
    { id: "Office", fields: [["current", zero, true], ["target", zero, true]] },
  ]);
  const html = await renderSemanticContributionFixture(fixture);
  const card = (id) => html.split('<li class="portal-catalog-resource">').find((row) => row.includes(` — ${id}</strong>`));
  for (const id of ["Kitchen", "DHW"]) {
    assert.match(card(id), /current: 0e0 unit.degree_celsius/);
    assert.match(card(id), /target: 0e0 unit.degree_celsius/);
    assert.match(card(id), /mode_changeable: false/);
    assert.match(card(id), /mode: auto/);
    assert.doesNotMatch(card(id), /withheld|availability=unavailable/);
  }
  assert.match(card("DHW"), /overrun: false/);
  assert.match(card("System"), /outdoor: 0e0 unit.degree_celsius/);
  assert.match(card("System"), /brand: &lt;empty&gt;/);
  assert.match(card("System"), /vendor: &lt;empty&gt;/);
  assert.match(card("Office"), /current: withheld;[^<]*availability=unavailable/);
  assert.match(card("Office"), /target: withheld;[^<]*availability=unavailable/);
  assert.doesNotMatch(card("Office"), /0e0|: false/);
});

test("PortalShell renders the provider-owned FM5 degraded verdict", async () => {
  for (const reason of ["EVIDENCE_STALE", "INCOHERENT_ACQUISITION"]) {
    const fixture = createSemanticContributionFixture([{ id: "FM5", fields: [
      ["mode", { kind: "text", text: "GPIO_ONLY" }],
      ["reason", { kind: "text", text: reason }],
      ["revision", { kind: "text", text: "fm5-g7-a42" }],
    ] }]);
    for (const fact of fixture.assets[0].snapshot.facts) fact.candidates[0].quality.availability = "degraded";
    for (const fact of fixture.assets[0].evaluation.facts) fact.effective_availability = "degraded";
    const html = await renderSemanticContributionFixture(fixture);
    assert.match(html, /mode: GPIO_ONLY/);
    assert.match(html, new RegExp(`reason: ${reason}`));
    assert.match(html, /revision: fm5-g7-a42/);
    assert.match(html, /availability=degraded/);
    assert.match(html, new RegExp(`mode: GPIO_ONLY.*reason: ${reason}.*revision: fm5-g7-a42`));
  }
});

// ---- The pages that a driver describes ----

async function driverPageShell(options = {}) {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const sourcePath = path.resolve(here, "../src/app.js");
  const source = await readFile(sourcePath, "utf8");
  return createPortalShellHarness({ source, sourcePath, elements: new Map(), ...options });
}

function pageElement(extra = {}) {
  return {
    value: "", textContent: "", innerHTML: "", disabled: false, hidden: false, style: {},
    classList: { toggle() {} }, querySelector: () => null, getAttribute: () => null,
    ...extra,
  };
}

function catalogOf(members) {
  return {
    contract: "helianthus.gateway.portal-catalog/v1",
    catalog_revision: "a".repeat(64),
    catalog_digest: "b".repeat(64),
    evaluation_instant: "2000-01-01T00:00:00Z",
    domains: [], contributions: [], resources: [], fields: [], actions: [], quarantines: [],
    descriptors: members.length === 0 ? [] : [{
      driver_id: "primary",
      diagnostics: members.map((member) => ({ id: member, member_id: member, kind: "action" })),
    }],
  };
}

const pageNav = ["nav-explorer", "nav-l7-catalog"];

function navigationElements(shell) {
  const elements = new Map(pageNav.map((role) => [role, pageElement({ hidden: true, disabled: true })]));
  const other = pageElement({ getAttribute: () => "section-configuration" });
  shell.querySelector = (selector) => {
    if (selector === "[data-nav-target]:not([disabled])") return other;
    return elements.get(selector.match(/^\[data-role="(nav-[a-z0-9-]+)"\]$/)?.[1]) || null;
  };
  return elements;
}

test("PortalShell renders the driver pages out of the navigation", async () => {
  const { shell } = await driverPageShell({ fetchImpl: () => { throw new Error("unexpected fetch"); } });
  shell.render = Object.getPrototypeOf(shell).render;
  shell.render();
  for (const role of pageNav) {
    assert.match(shell.innerHTML, new RegExp(`<button data-role="${role}" [^>]*disabled hidden>`), role);
  }
});

test("PortalShell has a driver page while the catalog describes it, and not after the instance stops", async () => {
  let members = [];
  const { shell, intervalCalls } = await driverPageShell({
    fetchImpl: async (url) => {
      const json = async () => {
        if (url === "api/v1/health") return { status: "ok" };
        if (url === "api/v1/bootstrap") return { capabilities: {}, endpoints: { portal_catalog: "/graphql/portal/v1", subscriptions: "/graphql/subscriptions" } };
        return { data: { portalCatalogV1: catalogOf(members) } };
      };
      return { ok: true, status: 200, json };
    },
  });
  const elements = navigationElements(shell);
  const activated = [];
  shell.activateSection = (target) => { activated.push(target); shell._activeSectionTarget = target; };

  const token = shell.beginBootstrapLifecycle();
  await shell.loadStatus(token, shell.bootstrapLifecycleAbort);
  await flush();
  for (const role of pageNav) assert.equal(elements.get(role).hidden, true, `${role} without a driver`);
  const poll = intervalCalls.find((interval) => interval.delay === 5000);
  assert.ok(poll, "the catalog is read again while the page is open");
  const next = async () => { poll.callback(); await flush(); };

  members = ["explorer_scan_start", "standard_services"];
  await next();
  for (const role of pageNav) {
    assert.equal(elements.get(role).hidden, false, `${role} with the driver`);
    assert.equal(elements.get(role).disabled, false, `${role} with the driver`);
  }

  shell._activeSectionTarget = "section-explorer";
  shell._l7CatalogLoaded = true;
  members = [];
  await next();
  for (const role of pageNav) {
    assert.equal(elements.get(role).hidden, true, `${role} after the stop`);
    assert.equal(elements.get(role).disabled, true, `${role} after the stop`);
  }
  assert.equal(activated.at(-1), "section-configuration", "an open page is left");
  assert.equal(shell._l7CatalogLoaded, false, "a later instance is read again");

  // Each page follows its own member.
  members = ["standard_services"];
  await next();
  assert.deepEqual(pageNav.map((role) => elements.get(role).hidden), [true, false]);
  members = ["explorer_scan_start"];
  await next();
  assert.deepEqual(pageNav.map((role) => elements.get(role).hidden), [false, true]);
});

test("PortalShell keeps the driver pages when a catalog read fails", async () => {
  let answer = async () => ({ ok: true, json: async () => ({ data: { portalCatalogV1: catalogOf(["explorer_scan_start"]) } }) });
  const { shell } = await driverPageShell({ fetchImpl: (...args) => answer(...args) });
  const elements = navigationElements(shell);
  shell._portalCatalogEndpoint = "/graphql/portal/v1";
  await shell.refreshDriverPages();
  assert.equal(elements.get("nav-explorer").hidden, false);
  for (const failure of [
    async () => { throw new Error("offline"); },
    async () => ({ ok: false, json: async () => ({ data: { portalCatalogV1: catalogOf([]) } }) }),
    async () => ({ ok: true, json: async () => ({ errors: [{ message: "no" }] }) }),
    async () => ({ ok: true, json: async () => ({ data: { portalCatalogV1: { contract: "other" } } }) }),
  ]) {
    answer = failure;
    await shell.refreshDriverPages();
    assert.equal(elements.get("nav-explorer").hidden, false);
  }
});

const explorerRoles = [
  "device", "kind", "opcode", "b509-opcode", "group-min", "group-max", "instance-max", "register-max", "b509-min", "b509-max",
  "status", "scan", "cancel", "progress", "progress-fill", "progress-text", "groups", "groups-body", "results", "results-body",
  "result-count", "type-select", "quick", "quick-group", "quick-instance", "quick-addr", "quick-result", "serial-result",
];

async function explorerShell(methods, { attributes, ingress = "" } = {}) {
  const driver = driverNamespace({
    methods, attributes, streams: ["explorer_scan_progress"],
  });
  const harness = await driverPageShell({ fetchImpl: driver.fetch });
  const elements = new Map(explorerRoles.map((role) => [role, pageElement()]));
  const element = (role) => elements.get(role);
  harness.shell.querySelector = (selector) => elements.get(selector.match(/^\[data-role="explorer-([a-z0-9-]+)"\]$/)?.[1]) || null;
  harness.shell._graphqlEndpoint = `${ingress}/graphql`;
  harness.shell._subscriptionEndpoint = `${ingress}/graphql/subscriptions`;
  for (const [role, value] of Object.entries({
    device: "21", kind: "b524", opcode: "06", "b509-opcode": "29", "group-min": "01", "group-max": "0a", "instance-max": "02",
    "register-max": "0030", "b509-min": "0100", "b509-max": "01ff", "type-select": "exp",
  })) element(role).value = value;
  const stream = () => harness.eventSources.at(-1);
  const scanEvent = (event) => stream().emit("next", {
    data: JSON.stringify({ data: { fixture_subscribe: { native: Buffer.from(JSON.stringify(event)).toString("base64") } } }),
  });
  return { ...harness, driver, element, stream, scanEvent };
}

const floatResult = { group: 3, instance: 1, addr: 15, addr_hex: "0x000F", raw_hex: "0000a841", raw_len: 4 };
const secondResult = { group: 3, instance: 1, addr: 16, addr_hex: "0x0010", raw_hex: "", raw_len: 0, error: "empty <response>" };

test("Explorer lists the devices that the driver holds", async () => {
  const { shell, element, driver } = await explorerShell({}, { attributes: { "query.devices": [
    { address: 8, device_id: "UNIT<1>" }, { address: 21, display_name: "Regulator", device_id: "REG" },
  ] } });
  element("device").value = "21";
  await shell.initExplorer();
  assert.equal(element("device").innerHTML,
    '<option value="">Select device...</option><option value="8">0x08 UNIT&lt;1&gt;</option><option value="21">0x15 Regulator</option>');
  assert.equal(element("device").value, "21", "the selection is kept");
  assert.equal(driver.queries.at(-1).url, "/graphql");
  assert.ok(!driver.queries.some(({ url }) => String(url).includes("registry/devices")));
});

for (const [kind, args] of [
  ["b524", { kind: "b524", target: 21, opcode: 6, group_min: 1, group_max: 10, instance_max: 2, register_max: 48 }],
  ["b509", { kind: "b509", target: 21, opcode: 0x29, b509_addr_min: 256, b509_addr_max: 511 }],
]) {
  test(`Explorer starts a ${kind} scan and follows it through the progress stream`, async () => {
    const { shell, element, driver, stream, scanEvent, eventSources } = await explorerShell(
      { explorer_scan_start: () => ({ status: "started" }) }, { ingress: "/api/hassio_ingress/fixture-token_0" });
    element("kind").value = kind;
    await shell.startExplorerScan();
    assert.deepEqual(driver.calls, [{ local: "explorer_scan_start", args }]);
    assert.equal(element("scan").disabled, true);
    assert.equal(element("cancel").disabled, false);

    const url = new URL(stream().url, "https://host.invalid");
    assert.equal(url.pathname, "/api/hassio_ingress/fixture-token_0/graphql/subscriptions");
    assert.equal(url.searchParams.get("sse"), "1");
    assert.equal(url.searchParams.get("query"), "subscription NativeStream($key: member_key_input!) { fixture_subscribe(key: $key) { native } }");
    assert.equal(JSON.parse(url.searchParams.get("variables")).key.local, "explorer_scan_progress");

    scanEvent({ event: "state", phase: "group_discovery", total_reads: 2, completed_reads: 0, progress: { percent: 0, description: "Reading groups" } });
    assert.equal(element("progress").style.display, "");
    assert.equal(element("progress-text").textContent, "0% — Reading groups");
    scanEvent({ event: "step", phase: "register_scan", total_reads: 2, completed_reads: 0, progress: { percent: 0 },
      group_result: { group: 3, group_hex: "03", exists: true, instanced: true, value: 1 } });
    assert.equal(element("groups-body").innerHTML, "<tr><td>0x03</td><td>yes</td><td>yes</td><td>1.00</td></tr>");
    scanEvent({ event: "step", phase: "register_scan", total_reads: 2, completed_reads: 1, progress: { percent: 50, description: "Half" }, register_result: floatResult });
    assert.equal(element("status").textContent, "register_scan (1/2)");
    assert.equal(element("progress-fill").style.width, "50%");
    assert.equal(element("result-count").textContent, "(1 registers)");
    scanEvent({ event: "step", phase: "register_scan", total_reads: 2, completed_reads: 2, progress: { percent: 100 }, register_result: secondResult });
    assert.equal(element("result-count").textContent, "(2 registers)");
    assert.match(element("results-body").innerHTML, /<td>0x000F<\/td><td>0000a841<\/td><td>21\.0000<\/td>/);
    assert.match(element("results-body").innerHTML, /class="explorer-error".*empty &lt;response&gt;/);
    assert.equal(stream().closed, false);

    // The value type is the operator's choice.
    element("type-select").value = "ulg";
    shell.recastExplorerResults();
    assert.match(element("results-body").innerHTML, /<td>0000a841<\/td><td>1101529088<\/td>/);

    scanEvent({ event: "end", phase: "done", total_reads: 2, completed_reads: 2, progress: { percent: 100 }, results: [floatResult] });
    assert.equal(element("status").textContent, "done (2/2)");
    assert.equal(element("result-count").textContent, "(1 registers)", "the end carries the whole scan");
    assert.equal(stream().closed, true);
    assert.equal(element("scan").disabled, false);
    assert.equal(element("cancel").disabled, true);
    assert.equal(eventSources.length, 1);
  });
}

test("Explorer cancels a running scan", async () => {
  const { shell, element, driver, stream, scanEvent } = await explorerShell({
    explorer_scan_start: () => ({ status: "started" }),
    explorer_scan_cancel: () => ({ status: "cancelled" }),
  });
  await shell.startExplorerScan();
  await shell.cancelExplorerScan();
  assert.deepEqual(driver.calls.at(-1), { local: "explorer_scan_cancel", args: {} });
  assert.equal(element("status").textContent, "Cancelled");
  scanEvent({ event: "end", phase: "cancelled", total_reads: 4, completed_reads: 1 });
  assert.equal(element("status").textContent, "cancelled (1/4)");
  assert.equal(stream().closed, true);
  assert.equal(element("scan").disabled, false);
});

test("Explorer shows a refused scan and the end of its stream", async () => {
  let reply = { error: { code: "SCAN_RUNNING", message: "a scan is running" } };
  const { shell, element, stream, scanEvent, eventSources } = await explorerShell({ explorer_scan_start: () => reply });
  await shell.startExplorerScan();
  assert.equal(element("status").textContent, "Error: a scan is running");
  assert.equal(eventSources.length, 0);
  assert.equal(element("scan").disabled, false);
  assert.equal(element("cancel").disabled, true);

  reply = { status: "started" };
  await shell.startExplorerScan();
  scanEvent({ event: "end", phase: "error", error: "source unavailable" });
  assert.equal(element("status").textContent, "Error: source unavailable");

  await shell.startExplorerScan();
  stream().emit("error");
  assert.equal(stream().closed, false, "an open source reconnects by itself");
  assert.equal(element("status").textContent, "Progress stream interrupted, reconnecting...");
  stream().emit("complete");
  assert.equal(stream().closed, true);
  assert.equal(element("status").textContent, "Progress stream ended");

  await shell.startExplorerScan();
  stream().readyState = 2;
  stream().emit("error");
  assert.equal(element("status").textContent, "Progress stream failed (gateway unreachable)");
  assert.equal(element("scan").disabled, false);

  await shell.startExplorerScan();
  stream().emit("next", { data: JSON.stringify({ errors: [{ message: "no such stream" }] }) });
  assert.equal(element("status").textContent, "Error: no such stream");
  assert.equal(stream().closed, true);
});

test("Explorer leaves no stream behind when the page goes or the element leaves", async () => {
  for (const leave of [
    (shell) => { shell._driverPages = new Set(["explorer"]); shell.applyDriverPages({ descriptors: [] }); },
    (shell) => shell.disconnectedCallback(),
  ]) {
    const { shell, element, stream, scanEvent } = await explorerShell({ explorer_scan_start: () => ({ status: "started" }) });
    await shell.startExplorerScan();
    scanEvent({ event: "state", phase: "register_scan", results: [floatResult] });
    leave(shell);
    assert.equal(stream().closed, true);
    const shown = element("results-body").innerHTML;
    scanEvent({ event: "step", phase: "register_scan", register_result: secondResult });
    assert.equal(element("results-body").innerHTML, shown, "a closed stream changes nothing");
  }
});

test("Explorer reads one register and the serial number", async () => {
  let register = floatResult;
  let identification = { target: 21, serial: "SYNTHETIC-1", chunks: [] };
  const { shell, element, driver } = await explorerShell({
    explorer_read: () => register,
    explorer_identification: () => identification,
  });
  element("quick-group").value = "03";
  element("quick-instance").value = "0a";
  element("quick-addr").value = "001f";
  await shell.explorerQuickRead();
  assert.deepEqual(driver.calls.at(-1), { local: "explorer_read", args: { kind: "b524", target: 21, opcode: 6, group: 3, instance: 10, addr: 31 } });
  assert.equal(element("quick-result").textContent, "0000a841 → 21.0000 (4B)");
  element("type-select").value = "hex";
  await shell.explorerQuickRead();
  assert.equal(element("quick-result").textContent, "0000a841 → 0000a841 (4B)");
  element("kind").value = "b509";
  await shell.explorerQuickRead();
  assert.deepEqual(driver.calls.at(-1), { local: "explorer_read", args: { kind: "b509", target: 21, opcode: 0x29, addr: 31 } });
  register = secondResult;
  await shell.explorerQuickRead();
  assert.equal(element("quick-result").textContent, "Error: empty <response>");

  await shell.explorerReadSerial();
  assert.deepEqual(driver.calls.at(-1), { local: "explorer_identification", args: { target: 21 } });
  assert.equal(element("serial-result").textContent, "SYNTHETIC-1");
  identification = { target: 21, serial: "", chunks: [] };
  await shell.explorerReadSerial();
  assert.equal(element("serial-result").textContent, "(empty)");
  identification = { error: { code: "SOURCE_UNAVAILABLE", message: "no source" } };
  await shell.explorerReadSerial();
  assert.equal(element("serial-result").textContent, "Error: no source");
});
