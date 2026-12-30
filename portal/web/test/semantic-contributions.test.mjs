import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import test from "node:test";
import vm from "node:vm";
import { servedCatalog } from "./graph-fixture.mjs";

const source = await readFile(new URL("../src/app.js", import.meta.url), "utf8");
const digest = (text) => createHash("sha256").update(text).digest("hex");
const clone = structuredClone;

function fixture(count = 6) {
  const catalog = {
    contract: "helianthus.gateway.portal-catalog/v1", catalog_revision: digest("revision"), catalog_digest: digest("catalog"), evaluation_instant: "synthetic-evaluation",
    domains: ["evse", "infrastructure", "pv", "storage", "thermal"].map((id) => ({ pack: { id: `helianthus.pack.${id}`, version: id === "storage" ? "1.1.0" : "1.0.0" }, source_state: "PRESENT" })),
    contributions: [], descriptors: [], resources: [], fields: [], actions: [], quarantines: [],
  };
  const assets = [];
  for (let i = 0; i < count; i++) {
    const identity = { driver_id: `fixture.driver.${i}`, manifest_id: `portal.fixture.${i}`, manifest_version: "1.0.0", digest: `sha256:${digest(`descriptor-${i}`)}` };
    const group = { id: "summary", order: 0, resource_context: "resource", label: { default: "Summary" } };
    const ref = { pack: { id: "helianthus.pack.pv", version: "1.0.0" }, id: "fixture.power", version: "1.0.0" };
    const key = { pack_id: ref.pack.id, pack_version: ref.pack.version, fact_id: ref.id, dimensions: [] };
    const revisions = { semantic: "1", identity: "2", facts: "3", services: "4", capabilities: "5" };
    const binding = { binding_id: "binding:fixture", source_epoch_id: "epoch:fixture", driver_generation: (2n ** 53n + 1n).toString(), asset_id: `asset:fixture:${i}`, state: "current" };
    const candidate = { binding_id: binding.binding_id, source_epoch_id: binding.source_epoch_id, driver_generation: binding.driver_generation, candidate_id: "candidate:fixture", revision: "7", key: clone(key), value: { kind: "quantity", quantity: { number: { coefficient: "0", exponent10: 0 }, unit: "unit.watt" } }, quality: { assertion: "native_observation", qualification: "qualified", promotion: "promoted", validity: "good", freshness: "fresh", availability: "available", reasons: [] } };
    const snapshot = { asset_id: binding.asset_id, snapshot_id: `snapshot:fixture:${i}`, revisions, bindings: [binding], facts: [{ key, subject: `resource:${i}`, candidates: [candidate], conflicts: [] }] };
    const tuple = { snapshot_id: snapshot.snapshot_id, revisions: clone(revisions) };
    const asset = { asset_id: snapshot.asset_id, snapshot, evaluation: { ...clone(tuple), evaluation_digest: `sha256:${digest("shared-evaluation")}`, facts: [{ candidate_id: candidate.candidate_id, candidate_revision: candidate.revision, freshness: "fresh", effective_availability: "available" }] }, projection: { ...clone(tuple), dispositions: [{ kind: "fact", item_id: ref.id, outcome: "exact", source_keys: [clone(key)], loss: [] }] }, selections: [] };
    const field = { id: "power", group: group.id, label: { default: "Power" }, ref, service_ref: { ...clone(ref), id: "fixture.service" }, capability_ref: { ...clone(ref), id: "fixture.read" }, unit_ref: { ...clone(ref), id: "unit.watt" }, order: 0 };
    catalog.contributions.push(identity);
    catalog.descriptors.push({ ...identity, descriptor_version: "helianthus.gateway.portal-descriptor/v1", groups: [group], fields: [field], views: [{ id: "summary", group: group.id, label: { default: "Readings" }, renderer: "summary", slot: "lens", lens: "fixture.lens", field_ids: [field.id], diagnostic_ids: [], order: 0 }], diagnostics: [] });
    catalog.resources.push({ resource_id: `resource:${i}`, domain: ref.pack.id, service_id: "fixture.service", capability_id: "fixture.read", contribution_driver_id: identity.driver_id, contribution_manifest_id: identity.manifest_id, contribution_manifest_version: identity.manifest_version, state: "CURRENT", source: { asset_id: snapshot.asset_id, snapshot_id: snapshot.snapshot_id, revision: JSON.stringify(revisions), evaluation_digest: "catalog-local-evaluation", binding_id: binding.binding_id, source_epoch: binding.source_epoch_id, driver_generation: binding.driver_generation, snapshot: clone(snapshot), evaluation: {}, projection: {}, selections: [] } });
    assets.push(asset);
  }
  return { catalog, assets };
}

function harness() {
  const document = { activeElement: null };
  const node = () => ({ innerHTML: "", textContent: "", attributes: {}, handlers: {}, setAttribute(k, v) { this.attributes[k] = v; }, addEventListener(k, f) { this.handlers[k] = f; }, focus() { document.activeElement = this; } });
  const list = node(), notice = node(), button = node(), search = node(), previous = node(), next = node();
  const elements = new Map([["semantic-list", list], ["semantic-notice", notice], ["semantic-refresh", button], ["semantic-previous", previous], ["semantic-next", next], ["search-input", search]]);
  const requests = [], queue = [], deadlines = [];
  const sandbox = { HTMLElement: class {}, document, customElements: { define() {} }, console, AbortController, TextEncoder, setTimeout(callback, delay) { deadlines.push(callback); return setTimeout(callback, delay); }, clearTimeout, fetch: async (url, init) => {
    requests.push({ url, body: JSON.parse(init.body), signal: init.signal });
    assert.ok(queue.length, "unexpected request");
    const next = queue.shift();
    if (next instanceof Error) throw next;
    return await next;
  } };
  vm.createContext(sandbox);
  vm.runInContext(`${source}\nglobalThis.Shell = PortalShell; globalThis.readQuery = PORTAL_SEMANTIC_QUERY; globalThis.renderCards = semanticContributionCards;`, sandbox);
  const shell = new sandbox.Shell(); shell.isConnected = true;
  shell.querySelector = (selector) => elements.get(selector.match(/data-role="([^"]+)"/)?.[1]) || null;
  shell.querySelectorAll = () => [];
  shell._portalCatalogEndpoint = "/fixture/catalog"; shell._semanticGraphqlEndpoint = "/fixture/graphql";
  shell.beginBootstrapLifecycle();
  shell._portalRead = { snapshot_operation: "semantic_snapshot", unavailable_operations: [] };
  shell.bindEvents();
  const respond = (data) => queue.push({ ok: true, json: async () => ({ data }) });
  return { shell, list, notice, button, previous, next, respond, search, document, requests, queue, renderCards: sandbox.renderCards, query: sandbox.readQuery, deadline: () => deadlines.at(-1)(),
    pair(f = fixture()) { respond({ portalCatalogV1: f.catalog }); respond({ semantic_snapshot: { assets: f.assets } }); },
    refresh: () => shell.loadSemanticPreview(list),
  };
}

const candidate = (f, index = 0) => f.assets[index].snapshot.facts[0].candidates[0];

test("M23 sixth contribution renders through production preview with the same pack and no family branch", async () => {
  const h = harness(), f = fixture(); h.pair(f);
  assert.equal(await h.refresh(), true);
  assert.equal((h.list.innerHTML.match(/class="portal-catalog-resource"/g) || []).length, 6);
  assert.match(h.list.innerHTML, /fixture.driver.5\/portal.fixture.5@1.0.0/);
  assert.match(h.list.innerHTML, /Power: 0e0 unit.watt/);
  assert.deepEqual(h.requests.map((request) => request.url), ["/fixture/catalog", "/fixture/graphql"]);
  assert.deepEqual(h.requests[1].body.variables.asset_ids, f.assets.map((asset) => asset.asset_id));
  assert.match(h.query, /on asset_snapshot_read \{ asset_id snapshot/);
  assert.match(h.query, /retained_observations \{ \.\.\.ReadSemanticRetainedObservationRecord/);
  assert.match(h.query, /evidence \{ \.\.\.ReadSemanticEvidenceRef/);
});

// pairOfInverters gives two resources of one asset their own reading, as a
// SunSpec endpoint with two units does.
function pairOfInverters(readings = ["12345", "43215"], ids = ["resource:inverter:first", "resource:inverter:second"]) {
  const f = fixture(1), [asset] = f.assets, [resource] = f.catalog.resources, [fact] = asset.snapshot.facts;
  const resources = ids.map((resource_id) => ({ resource_id, kind: "resource.inverter", state: "current", anchor: {} }));
  const facts = ids.map((text, at) => {
    const own = clone(fact), key = { ...clone(fact.key), dimensions: [{ id: "fixture.dimension.inverter", value: { kind: "text", text } }] };
    Object.assign(own, { key, subject: text });
    Object.assign(own.candidates[0], { key: clone(key), candidate_id: `candidate:${at}`, value: { kind: "quantity", quantity: { number: { coefficient: readings[at], exponent10: -1 }, unit: "unit.watt" } } });
    return own;
  });
  asset.snapshot.facts = facts;
  asset.evaluation.facts = facts.map((own) => ({ ...clone(asset.evaluation.facts[0]), candidate_id: own.candidates[0].candidate_id }));
  asset.projection.dispositions[0].source_keys = facts.map((own) => clone(own.key));
  f.catalog.resources = ids.map((resource_id) => ({ ...clone(resource), resource_id, source: { ...clone(resource.source), snapshot: { ...clone(asset.snapshot), resources } } }));
  return { ...f, ids };
}

const cardOf = (html, id) => html.split("<li").find((card) => card.includes(id)) ?? "";

test("two resources of one asset show their own readings on the overview", async () => {
  const h = harness(), f = pairOfInverters(); h.pair(f);
  assert.equal(await h.refresh(), true);
  const [first, second] = f.ids.map((id) => cardOf(h.list.innerHTML, id));
  assert.match(first, /Power: 12345e-1 unit.watt/); assert.doesNotMatch(first, /43215/);
  assert.match(second, /Power: 43215e-1 unit.watt/); assert.doesNotMatch(second, /12345/);
  assert.equal(h.requests.length, 2);
});

test("a resource without a reading does not show the reading or the report of its sibling", async () => {
  const h = harness(), f = pairOfInverters(), [asset] = f.assets;
  asset.snapshot.facts.pop(); asset.projection.dispositions[0].source_keys.pop();
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(cardOf(h.list.innerHTML, f.ids[0]), /Power: 12345e-1 unit.watt/);
  const absent = cardOf(h.list.innerHTML, f.ids[1]);
  assert.match(absent, /Power: unknown/); assert.match(absent, /Projection: unknown/);
  assert.doesNotMatch(absent, /12345|Projection: exact/);
  // An omission that names no source is about every resource, with its reason.
  asset.projection.dispositions.push({ kind: "fact", item_id: "fixture.power", outcome: "withheld", reason: "fixture.reason", source_keys: [], loss: [] });
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(cardOf(h.list.innerHTML, f.ids[1]), /Projection: withheld; reason=fixture.reason/);
});

// reportEachRow gives each row the report that the host makes for it: the items
// have the names of its target, and it cites the fact of that row alone.
function reportEachRow(f, outcome = "exact") {
  f.catalog.resources.forEach((resource, at) => {
    resource.source.projection = { dispositions: [{ kind: "fact", item_id: "projection.fixture.power", outcome, source_keys: [clone(f.assets[0].snapshot.facts[at].key)], loss: [] }] };
  });
}

// expireSecond ends the reading of the second inverter. The shared read has one
// outcome for the fact on the whole asset.
function expireSecond(f) {
  const [asset] = f.assets;
  Object.assign(asset.evaluation.facts[1], { freshness: "expired", effective_availability: "unavailable" });
  Object.assign(asset.projection.dispositions[0], { outcome: "withheld", reason: "fixture.fact_unavailable" });
}

test("an expired reading does not withhold the fresh reading of its sibling", async () => {
  const h = harness(), f = pairOfInverters(); expireSecond(f); reportEachRow(f);
  h.pair(f); assert.equal(await h.refresh(), true);
  const [first, second] = f.ids.map((id) => cardOf(h.list.innerHTML, id));
  assert.match(first, /Power: 12345e-1 unit.watt/); assert.match(first, /Projection: exact/); assert.doesNotMatch(first, /fact_unavailable|43215/);
  assert.match(second, /Power: withheld/); assert.match(second, /freshness=expired/);
  assert.match(second, /Projection: withheld; reason=fixture.fact_unavailable/); assert.doesNotMatch(second, /12345|43215/);
});

test("a reading beyond the source keys of the shared outcome is shown with the report of its row", async () => {
  const h = harness(), f = pairOfInverters(); f.assets[0].projection.dispositions[0].source_keys.pop(); reportEachRow(f, "transformed");
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(cardOf(h.list.innerHTML, f.ids[0]), /Power: 12345e-1/); assert.match(cardOf(h.list.innerHTML, f.ids[0]), /Projection: exact/);
  assert.match(cardOf(h.list.innerHTML, f.ids[1]), /Power: 43215e-1/); assert.match(cardOf(h.list.innerHTML, f.ids[1]), /Projection: transformed/);
});

// The report of a row states the mapping, so it does not release a reading that
// has a cause of its own.
for (const [label, change] of [
  ["an open conflict", (f) => { f.assets[0].snapshot.facts[0].conflicts = [{ conflict_id: "conflict:fixture", state: "open" }]; }],
  ["a pending source", (f) => { candidate(f).quality.reasons = ["unknown_pending_normative_source"]; }],
  ["an unqualified candidate", (f) => { candidate(f).quality.qualification = "unknown"; }],
  ["a withheld row report", (f) => { f.catalog.resources[0].source.projection.dispositions[0].outcome = "withheld"; }],
  ["no row report", (f) => { f.catalog.resources[0].source.projection = { dispositions: [] }; }],
]) test(`a reading with ${label} stays withheld beside an expired sibling`, async () => {
  const h = harness(), f = pairOfInverters(); expireSecond(f); reportEachRow(f); change(f);
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(cardOf(h.list.innerHTML, f.ids[0]), /Power: withheld/); assert.doesNotMatch(h.list.innerHTML, /Power: 12345e-1/);
});

test("an outcome that covers one resource alone is not replaced by the report of the row", async () => {
  const h = harness(), f = pairOfInverters(); reportEachRow(f);
  const [asset] = f.assets; asset.snapshot.facts.pop(); asset.projection.dispositions[0].source_keys.pop();
  asset.projection.dispositions[0].outcome = "withheld";
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(cardOf(h.list.innerHTML, f.ids[0]), /Power: withheld/);
});

test("a page that names its resources shows each one under its own group", async () => {
  const h = harness(), f = pairOfInverters(), [descriptor] = f.catalog.descriptors;
  const group = (id, resource_context) => ({ id, order: descriptor.groups.length, resource_context, label: { default: id } });
  const [field] = descriptor.fields, [view] = descriptor.views;
  Object.assign(descriptor, { groups: [], fields: [], views: [] });
  for (const [id, context] of [["first", f.ids[0]], ["second", f.ids[1]], ["kind", "resource.inverter"], ["other-kind", "resource.meter"], ["slot", "service"]]) {
    descriptor.groups.push(group(id, context));
    descriptor.fields.push({ ...clone(field), id: `power-${id}`, group: id });
    descriptor.views.push({ ...clone(view), id: `view-${id}`, group: id, label: { default: `Readings of ${id}` }, field_ids: [`power-${id}`] });
  }
  h.pair(f); assert.equal(await h.refresh(), true);
  for (const [at, own, reading] of [[0, "first", /Power: 12345e-1/], [1, "second", /Power: 43215e-1/]]) {
    const card = cardOf(h.list.innerHTML, f.ids[at]);
    assert.deepEqual([...card.matchAll(/Readings of ([a-z-]+)/g)].map(([, id]) => id), [own, "kind", "slot"]);
    assert.match(card, reading);
  }
});

test("a group that names one resource stays off its sibling beside a group for the kind", async () => {
  const h = harness(), f = pairOfInverters(), [descriptor] = f.catalog.descriptors;
  const [field] = descriptor.fields, [view] = descriptor.views;
  Object.assign(descriptor, { groups: [], fields: [], views: [] });
  for (const [order, [id, resource_context]] of [["kind", "resource.inverter"], ["second", f.ids[1]]].entries()) {
    descriptor.groups.push({ id, order, resource_context, label: { default: id } });
    descriptor.fields.push({ ...clone(field), id: `power-${id}`, group: id });
    descriptor.views.push({ ...clone(view), id: `view-${id}`, group: id, label: { default: `Readings of ${id}` }, field_ids: [`power-${id}`] });
  }
  h.pair(f); assert.equal(await h.refresh(), true);
  for (const [at, groups] of [[0, ["kind"]], [1, ["kind", "second"]]]) {
    assert.deepEqual([...cardOf(h.list.innerHTML, f.ids[at]).matchAll(/Readings of ([a-z]+)/g)].map(([, id]) => id), groups);
  }
});

// groupPage gives the page of a fixture one group with a field and a view for
// each entry of id, resource context and lens.
function groupPage(f, groups) {
  const [descriptor] = f.catalog.descriptors, [field] = descriptor.fields, [view] = descriptor.views;
  Object.assign(descriptor, { groups: [], fields: [], views: [] });
  for (const [order, [id, resource_context, lens = view.lens]] of groups.entries()) {
    descriptor.groups.push({ id, order, resource_context, label: { default: id } });
    descriptor.fields.push({ ...clone(field), id: `power-${id}`, group: id });
    descriptor.views.push({ ...clone(view), id: `view-${id}`, group: id, lens, label: { default: `Readings of ${id}` }, field_ids: [`power-${id}`] });
  }
}
const groupsOf = (html, id) => [...cardOf(html, id).matchAll(/Readings of ([a-z]+)/g)].map(([, group]) => group);

// The first resource has the word of the service, or the name of the kind, as
// its identifier.
for (const id of ["service", "resource.inverter"]) test(`a group that names the resource ${id} stays off its sibling`, async () => {
  const h = harness(), f = pairOfInverters(undefined, [id, "resource:other"]);
  groupPage(f, [["named", id], ["own", "resource:other"]]);
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((resource) => groupsOf(h.list.innerHTML, `— ${resource}<`)), [["named"], ["own"]]);
});

// Two groups with one context name two lenses. The lens reads of the fixture hold
// both inverters in the first lens and only the second inverter in the other.
function lensPair() {
  const h = harness(), f = pairOfInverters(), cut = `sha256:${digest("cut")}`, elements = servedCatalog();
  f.catalog.resources.forEach((resource) => { resource.source.revision = cut; });
  groupPage(f, [["flow", "service", "lens.energy_flow"], ["electrical", "service", "lens.electrical"]]);
  const page = (lens, ids, more) => ({ semantic_lens: JSON.stringify({ catalog: elements.digest, lens, entry: { kind: "lens_roots", lens },
    cut: { cut_id: cut, completeness: "complete", members: [{ asset_id: f.assets[0].asset_id, snapshot_id: f.assets[0].snapshot.snapshot_id }] },
    resources: ids.map((resource_id) => ({ asset_id: f.assets[0].asset_id, depth: 0, resource: { resource_id } })), ...more }) });
  const catalog = () => h.respond({ semantic_element_catalog: JSON.stringify(elements) });
  const read = () => {
    h.pair(f); catalog();
    h.respond(page("lens.energy_flow", [f.ids[0]], { next_page: "pt1.second" })); h.respond(page("lens.energy_flow", [f.ids[1]]));
    h.respond(page("lens.electrical", [f.ids[1]]));
  };
  return { h, f, cut, page, catalog, read };
}

test("a group whose lens excludes the resource shows nothing on the overview", async () => {
  const { h, f, cut, read } = lensPair();
  read(); assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((id) => groupsOf(h.list.innerHTML, id)), [["flow"], ["flow", "electrical"]]);
  assert.equal((cardOf(h.list.innerHTML, f.ids[0]).match(/Power: 12345e-1/g) || []).length, 1);
  // The members are those of the host: at the cut of the rows, from the roots
  // outwards, to the depth that the lens declares.
  const query = (lens, depth, more = "") => `query PortalGraph { semantic_lens(lens:"${lens}",entry:{kind:"lens_roots",lens:"${lens}"},direction:"outgoing",depth:${depth},page_size:4096,cut_id:"${cut}"${more}) }`;
  assert.deepEqual(h.requests.slice(3).map((request) => request.body.query), [query("lens.energy_flow", 16), query("lens.energy_flow", 16, ',page_token:"pt1.second"'), query("lens.electrical", 0)]);
});

test("the overview reads again when the cut of the rows is gone, and then leaves out the groups of an unread lens", async () => {
  const { h, f, page, catalog, read } = lensPair();
  h.pair(f); catalog(); h.queue.push({ ok: true, json: async () => ({ errors: [{ message: "cut is not retained" }] }) });
  read(); assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((id) => groupsOf(h.list.innerHTML, id)), [["flow"], ["flow", "electrical"]]);
  for (let attempt = 0; attempt < 3; attempt++) {
    h.pair(f); catalog(); h.respond(page("lens.energy_flow", f.ids)); h.queue.push({ ok: false, json: async () => ({}) });
  }
  assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((id) => groupsOf(h.list.innerHTML, id)), [["flow"], ["flow"]]);
});

test("cards without lens evidence show no group that depends on it", () => {
  const { h, f } = lensPair();
  // The caller gives no members, so neither lens proves the binding.
  for (const id of f.ids) assert.deepEqual(groupsOf(h.renderCards(f.catalog, f.assets), id), []);
});

test("an unread lens leaves a row whose groups all name it unchanged", async () => {
  const { h, f, catalog } = lensPair(), [descriptor] = f.catalog.descriptors;
  // Only the second inverter has a group for another lens beside the first one.
  groupPage(f, [["one", f.ids[0], "lens.electrical"], ["two", f.ids[1], "lens.electrical"], ["flow", f.ids[1], "lens.energy_flow"]]);
  for (let attempt = 0; attempt < 3; attempt++) {
    h.pair(f); catalog();
    // Only the last attempt reads on after a refused lens.
    for (let lens = 0; lens < (attempt < 2 ? 1 : 2); lens++) h.queue.push({ ok: false, json: async () => ({}) });
  }
  assert.equal(await h.refresh(), true);
  assert.equal(descriptor.groups.length, 3);
  assert.deepEqual(f.ids.map((id) => groupsOf(h.list.innerHTML, id)), [["one"], []]);
});

test("a group with an action shows a row that is outside the lens of the group with the reading", async () => {
  const { h, f, catalog, page } = lensPair(), [descriptor] = f.catalog.descriptors;
  groupPage(f, [["reading", "service", "lens.electrical"], ["controls", "service", ""]]);
  descriptor.fields = descriptor.fields.filter((field) => field.group === "reading");
  Object.assign(descriptor.views[1], { renderer: "session_controls", slot: "panel", field_ids: [] });
  f.catalog.actions = f.catalog.resources.map((row) => ({ ...clone(row), id: `publish-${row.resource_id}`, native_member_id: "publish", discoverable: true, enabled: true }));
  h.pair(f); catalog(); h.respond(page("lens.electrical", [f.ids[1]]));
  assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((id) => groupsOf(h.list.innerHTML, id)), [["controls"], ["reading"]]);
  const [first, second] = f.ids.map((id) => cardOf(h.list.innerHTML, id));
  assert.match(first, new RegExp(`Action: publish-${f.ids[0]}`)); assert.doesNotMatch(first, /Power/);
  assert.match(second, /Power: 43215e-1/);
  // A lens that cannot be read does not prove that the action binds the row.
  for (let attempt = 0; attempt < 3; attempt++) { h.pair(f); catalog(); h.queue.push({ ok: false, json: async () => ({}) }); }
  assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((id) => groupsOf(h.list.innerHTML, id)), [[], []]);
});

test("an action that one of two groups without a field can hold is shown once and under neither", async () => {
  const h = harness(), f = pairOfInverters(), [descriptor] = f.catalog.descriptors;
  // The host binds one group. The action of the other one needs a capability that
  // the row does not have, and the catalog states neither.
  groupPage(f, [["bound", "service", ""], ["unbound", "service", ""]]);
  descriptor.fields = [];
  descriptor.diagnostics = [{ id: "diagnostic-unbound", label: { default: "Diagnostic of unbound" }, kind: "fixture", member_id: "unbound", order: 0 }];
  descriptor.views.forEach((view) => Object.assign(view, { renderer: "session_controls", field_ids: [] }));
  descriptor.views[1].diagnostic_ids = ["diagnostic-unbound"];
  f.catalog.actions = f.catalog.resources.map((row) => ({ ...clone(row), id: `publish-${row.resource_id}`, native_member_id: "publish", discoverable: true, enabled: true }));
  f.catalog.resources.forEach((row) => { row.source.projection = { manifest: { lens: "fixture.lens" }, dispositions: [] }; });
  const actionsOf = (html, id) => [...cardOf(html, `— ${id}<`).matchAll(/Action: ([^<]+)</g)].map(([, action]) => action);
  h.pair(f); assert.equal(await h.refresh(), true);
  const lens = (id) => h.renderCards(f.catalog, [], { lens: id, facts: [], relations: [] });
  for (const html of [h.list.innerHTML, lens("fixture.lens")]) {
    for (const id of f.ids) assert.deepEqual(actionsOf(html, id), [`publish-${id}`]);
    assert.doesNotMatch(html, /Readings of|Diagnostic of unbound/);
  }
  assert.doesNotMatch(lens("fixture.other"), /Action:/);
  // One group alone holds the action, so the card names it.
  descriptor.groups.pop(); descriptor.views.pop();
  h.pair(f); assert.equal(await h.refresh(), true);
  for (const id of f.ids) {
    assert.deepEqual(groupsOf(h.list.innerHTML, id), ["bound"]);
    assert.deepEqual(actionsOf(h.list.innerHTML, id), [`publish-${id}`]);
  }
});

test("an unread lens does not give the action to the other group without a field", async () => {
  const { h, f, catalog, page } = lensPair(), [descriptor] = f.catalog.descriptors;
  groupPage(f, [["flow", "service", "lens.electrical"], ["controls", "service", ""]]);
  descriptor.fields = [];
  descriptor.views.forEach((view) => Object.assign(view, { renderer: "session_controls", field_ids: [] }));
  f.catalog.actions = f.catalog.resources.map((row) => ({ ...clone(row), id: `publish-${row.resource_id}`, native_member_id: "publish", discoverable: true, enabled: true }));
  const actions = (id) => (cardOf(h.list.innerHTML, `— ${id}<`).match(/Action: publish-/g) || []).length;
  // The first inverter is outside the lens, so only the other group can bind it.
  h.pair(f); catalog(); h.respond(page("lens.electrical", [f.ids[1]]));
  assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((id) => [groupsOf(h.list.innerHTML, `— ${id}<`), actions(id)]), [[["controls"], 1], [[], 1]]);
  for (let attempt = 0; attempt < 3; attempt++) { h.pair(f); catalog(); h.queue.push({ ok: false, json: async () => ({}) }); }
  assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((id) => [groupsOf(h.list.innerHTML, `— ${id}<`), actions(id)]), [[[], 1], [[], 1]]);
});

test("the overview shows every inverter of an endpoint with 32 units in parts", async () => {
  const readings = Array.from({ length: 32 }, (_, at) => String(1001 + at * 10));
  const h = harness(), f = pairOfInverters(readings, readings.map((_, at) => `resource:inverter:${String(at).padStart(2, "0")}`));
  const shown = () => [...h.list.innerHTML.matchAll(/— (resource:inverter:\d+)<[\s\S]*?Power: (\d+)e-1/g)].map(([, id, reading]) => [id, reading]);
  const rows = f.ids.map((id, at) => [id, readings[at]]);
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.deepEqual(shown(), rows.slice(0, 16));
  assert.match(h.notice.textContent, /Contributions 1-16 of 32\./);
  assert.deepEqual([h.previous.hidden, h.previous.disabled, h.next.hidden, h.next.disabled], [false, true, false, false]);
  const press = async (button) => { button.focus(); h.pair(f); button.handlers.click(); await new Promise(setImmediate); };
  await press(h.next);
  assert.deepEqual(shown(), rows.slice(16));
  assert.match(h.notice.textContent, /Contributions 17-32 of 32\./);
  assert.deepEqual([h.previous.disabled, h.next.disabled], [false, true]);
  assert.equal(h.document.activeElement, h.button);
  // A refresh stays on its part, and a failed one keeps the part and its cards.
  h.pair(f); assert.equal(await h.refresh(), true); assert.deepEqual(shown(), rows.slice(16));
  h.queue.push(new Error("synthetic failure"));
  h.previous.handlers.click(); await new Promise(setImmediate);
  assert.match(h.notice.textContent, /historical last valid/); assert.deepEqual(shown(), rows.slice(16));
  await press(h.previous); assert.deepEqual(shown(), rows.slice(0, 16));
  // Fewer devices need no controls.
  await press(h.next); const few = pairOfInverters(); h.pair(few); assert.equal(await h.refresh(), true);
  assert.equal((h.list.innerHTML.match(/class="portal-catalog-resource"/g) || []).length, 2);
  assert.deepEqual([h.previous.hidden, h.next.hidden], [true, true]);
});

test("the overview shows 32 inverters whose catalog repeats the records of a large asset", async () => {
  const limit = 4 * 1024 * 1024, readings = Array.from({ length: 32 }, (_, at) => String(1001 + at * 10));
  const h = harness(), f = pairOfInverters(readings, readings.map((_, at) => `resource:inverter:${String(at).padStart(2, "0")}`));
  const retained_observations = [{ contract: "x".repeat(limit / 16) }];
  for (const { snapshot } of [f.assets[0], ...f.catalog.resources.map((row) => row.source)]) Object.assign(snapshot, { retained_observations });
  assert.ok(JSON.stringify(f.catalog).length > limit); assert.ok(JSON.stringify(f.assets).length < limit);
  const shown = () => [...h.list.innerHTML.matchAll(/— (resource:inverter:\d+)<[\s\S]*?Power: (\d+)e-1/g)].map(([, id, reading]) => [id, reading]);
  const rows = f.ids.map((id, at) => [id, readings[at]]);
  h.pair(f); assert.equal(await h.refresh(), true); assert.deepEqual(shown(), rows.slice(0, 16));
  h.pair(f); h.next.handlers.click(); await new Promise(setImmediate); assert.deepEqual(shown(), rows.slice(16));
});

// Three readable fields give each card 41 nodes, so 16 cards exceed the budget.
function threeFields(f) {
  const [descriptor] = f.catalog.descriptors, [field] = descriptor.fields;
  descriptor.fields = [0, 1, 2].map((order) => ({ ...clone(field), id: `power-${order}`, order }));
  descriptor.views[0].field_ids = descriptor.fields.map((row) => row.id);
  return f;
}

for (const count of [16, 17, 32]) test(`the overview reaches each of ${count} resources whose cards exceed the budget in one part`, async () => {
  const readings = Array.from({ length: count }, (_, at) => String(1001 + at * 10));
  const h = harness(), f = threeFields(pairOfInverters(readings, readings.map((_, at) => `resource:inverter:${String(at).padStart(2, "0")}`)));
  const shown = () => [...h.list.innerHTML.matchAll(/— (resource:inverter:\d+)</g)].map(([, id]) => id);
  const press = async (button) => { h.pair(f); button.handlers.click(); await new Promise(setImmediate); };
  h.pair(f); assert.equal(await h.refresh(), true);
  for (let from = 0; from < count; from += 8) {
    if (from) await press(h.next);
    const to = Math.min(from + 8, count);
    assert.deepEqual(shown(), f.ids.slice(from, to));
    assert.match(h.notice.textContent, new RegExp(`Contributions ${from + 1}-${to} of ${count}\\.`));
    assert.match(cardOf(h.list.innerHTML, f.ids[to - 1]), new RegExp(`Power: ${readings[to - 1]}e-1`));
    assert.deepEqual([h.previous.disabled, h.next.disabled], [from === 0, to === count]);
  }
  await press(h.previous);
  assert.equal(shown()[0], f.ids[(Math.ceil(count / 8) - 2) * 8]);
});

test("a later part with larger cards is halved from its own first card", async () => {
  const readings = Array.from({ length: 32 }, (_, at) => String(1001 + at * 10));
  const h = harness(), f = pairOfInverters(readings, readings.map((_, at) => `resource:inverter:${String(at).padStart(2, "0")}`));
  const shown = () => [...h.list.innerHTML.matchAll(/— (resource:inverter:\d+)</g)].map(([, id]) => id);
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.deepEqual(shown(), f.ids.slice(0, 16));
  h.pair(threeFields(f)); h.next.handlers.click(); await new Promise(setImmediate);
  assert.deepEqual(shown(), f.ids.slice(16, 24));
  h.pair(f); h.next.handlers.click(); await new Promise(setImmediate);
  assert.deepEqual(shown(), f.ids.slice(24));
});

test("a fact of a sibling whose qualifier has the identifier of the resource stays with the sibling", async () => {
  // The second inverter has both facts. The first one gives the identifier of the
  // first inverter as a qualifier.
  for (const position of ["before", "after"]) {
    const h = harness(), f = pairOfInverters(), [asset] = f.assets;
    const qualifier = { id: "fixture.dimension.qualifier", value: { kind: "text", text: f.ids[0] } };
    const subject = { id: "fixture.dimension.inverter", value: { kind: "text", text: f.ids[1] } };
    const dimensions = position === "before" ? [qualifier, subject] : [subject, qualifier];
    const [fact] = asset.snapshot.facts;
    fact.key.dimensions = clone(dimensions); fact.candidates[0].key.dimensions = clone(dimensions);
    asset.projection.dispositions[0].source_keys[0].dimensions = clone(dimensions);
    // The report of each row, as the host gives it. The shared read has null for
    // the absent members of a value.
    const keys = clone(asset.projection.dispositions[0].source_keys);
    for (const row of [fact.key, fact.candidates[0].key, asset.projection.dispositions[0].source_keys[0]]) for (const dimension of row.dimensions) Object.assign(dimension.value, { quantity: null, boolean: null });
    f.catalog.resources.forEach((resource, at) => {
      resource.source.projection = { dispositions: [{ kind: "fact", item_id: "fixture.power", outcome: "exact", source_keys: at ? keys : [], loss: [] }] };
    });
    h.pair(f); assert.equal(await h.refresh(), true);
    const [first, second] = f.ids.map((id) => cardOf(h.list.innerHTML, `— ${id}<`));
    assert.match(first, /Power: unknown/); assert.doesNotMatch(first, /12345|43215/);
    assert.match(second, /Power: 12345e-1/); assert.match(second, /Power: 43215e-1/);
  }
});

test("a group for another capability of the resource shows nothing on its card", async () => {
  const h = harness(), f = pairOfInverters();
  groupPage(f, [["read", f.ids[0]], ["other", f.ids[0]], ["bare", f.ids[0]], ["second", f.ids[1]]]);
  const [descriptor] = f.catalog.descriptors;
  descriptor.fields.find((field) => field.group === "other").capability_ref.id = "fixture.other";
  descriptor.fields = descriptor.fields.filter((field) => field.group !== "bare");
  descriptor.diagnostics = descriptor.groups.map(({ id }, order) => ({ id: `diagnostic-${id}`, label: { default: `Diagnostic of ${id}` }, kind: "fixture", member_id: id, order }));
  descriptor.views.forEach((view) => { view.diagnostic_ids = [`diagnostic-${view.group}`]; if (view.group !== "read" && view.group !== "second") view.field_ids = []; });
  h.pair(f); assert.equal(await h.refresh(), true);
  const card = cardOf(h.list.innerHTML, f.ids[0]);
  assert.deepEqual(groupsOf(h.list.innerHTML, f.ids[0]), ["read"]);
  assert.deepEqual([...card.matchAll(/Diagnostic: Diagnostic of ([a-z]+)/g)].map(([, id]) => id), ["read"]);
  assert.match(card, /Power: 12345e-1/);
});

test("a group with a later field of the capability shows nothing beside the action that binds the row", async () => {
  const h = harness(), f = pairOfInverters(); f.catalog.resources.pop();
  groupPage(f, [["action", f.ids[0]], ["other", f.ids[0]]]);
  const [descriptor] = f.catalog.descriptors, other = descriptor.fields.find((field) => field.group === "other");
  // The host binds a group by its first field, so the later field binds nothing.
  descriptor.fields = [{ ...clone(other), id: "first-other", capability_ref: { ...clone(other.capability_ref), id: "fixture.other" } }, other];
  descriptor.views[0].field_ids = [];
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.deepEqual(groupsOf(h.list.innerHTML, f.ids[0]), ["action"]);
  assert.doesNotMatch(cardOf(h.list.innerHTML, f.ids[0]), /12345/);
});

test("two rows of one page with different kinds and services do not share a fact on the overview", async () => {
  const h = harness(), f = pairOfInverters(), [descriptor] = f.catalog.descriptors;
  for (const { source: { snapshot } } of f.catalog.resources) { snapshot.resources = clone(snapshot.resources); snapshot.resources[1].kind = "resource.refrigerant_circuit"; }
  const [first, second] = f.catalog.resources;
  second.service_id = "fixture.other";
  descriptor.fields.push({ ...clone(descriptor.fields[0]), id: "power-other", order: 1, service_ref: { ...clone(descriptor.fields[0].service_ref), id: second.service_id } });
  descriptor.views[0].field_ids.push("power-other");
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(cardOf(h.list.innerHTML, first.resource_id), /Power: 12345e-1/); assert.doesNotMatch(cardOf(h.list.innerHTML, first.resource_id), /43215/);
  assert.match(cardOf(h.list.innerHTML, second.resource_id), /Power: 43215e-1/); assert.doesNotMatch(cardOf(h.list.innerHTML, second.resource_id), /12345/);
});

// Each part of the resource record that decides the scope of a fact.
for (const [label, change, sibling] of [
  ["a sibling without a row", (rows) => rows, false],
  ["a withdrawn sibling", (rows) => { rows[1].state = "withdrawn"; return rows; }, true],
  ["a resource of another kind", (rows) => { rows[1].kind = "resource.meter"; return rows; }, true],
]) test(`one row scopes its facts beside ${label}`, async () => {
  const h = harness(), f = pairOfInverters();
  f.catalog.resources = f.catalog.resources.slice(0, 1);
  const snapshot = f.catalog.resources[0].source.snapshot;
  snapshot.resources = change(clone(snapshot.resources));
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: 12345e-1/);
  assert.equal(/43215/.test(h.list.innerHTML), sibling);
});

for (const [label, link] of [
  ["an anchor", (snapshot, part, owner) => snapshot.resources.push({ resource_id: part, kind: "resource.phase", state: "current", anchor: { parent: owner } })],
  ["a relation from it", (snapshot, part, owner) => snapshot.relations.push({ from: part, to: owner, state: "qualified" })],
  ["a relation to it", (snapshot, part, owner) => snapshot.relations.push({ from: owner, to: part, state: "qualified" })],
]) test(`a fact belongs to the resource that ${label} connects, and not through its sibling`, async () => {
  const h = harness(), f = pairOfInverters(), [asset] = f.assets;
  f.catalog.resources.forEach((resource, at) => {
    const snapshot = resource.source.snapshot;
    snapshot.resources = clone(snapshot.resources); snapshot.relations = [{ from: f.ids[0], to: f.ids[1], state: "qualified" }];
    f.ids.forEach((owner, index) => link(snapshot, `resource:part:${index}`, owner));
    const text = `resource:part:${at}`, fact = asset.snapshot.facts[at];
    fact.key.dimensions[0].value.text = fact.candidates[0].key.dimensions[0].value.text = asset.projection.dispositions[0].source_keys[at].dimensions[0].value.text = text;
  });
  h.pair(f); assert.equal(await h.refresh(), true);
  for (const [at, own, other] of [[0, /Power: 12345e-1/, /43215/], [1, /Power: 43215e-1/, /12345/]]) {
    assert.match(cardOf(h.list.innerHTML, f.ids[at]), own); assert.doesNotMatch(cardOf(h.list.innerHTML, f.ids[at]), other);
  }
  // A candidate relation connects nothing.
  for (const { source: { snapshot } } of f.catalog.resources) { snapshot.relations.forEach((row) => { row.state = "candidate"; }); snapshot.resources.forEach((row) => { row.anchor = {}; }); }
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.doesNotMatch(h.list.innerHTML, /12345|43215/);
});

test("a lens view shows each resource with its own report and the lens that the report names", () => {
  const h = harness(), f = pairOfInverters(), [asset] = f.assets;
  delete f.catalog.descriptors[0].views[0].lens;
  f.catalog.resources.forEach((resource, at) => {
    // The items of the report have the names of its target.
    Object.assign(resource.source, { evaluation: clone(asset.evaluation), projection: { manifest: { lens: "fixture.lens" },
      dispositions: [{ kind: "fact", item_id: "projection.fixture.power", outcome: "exact", source_keys: [clone(asset.snapshot.facts[at].key)], loss: [] }] } });
  });
  const cards = (lens) => h.renderCards(f.catalog, [], { lens, facts: asset.snapshot.facts, relations: [] });
  assert.match(cardOf(cards("fixture.lens"), f.ids[0]), /Power: 12345e-1 unit.watt/);
  assert.match(cardOf(cards("fixture.lens"), f.ids[1]), /Power: 43215e-1 unit.watt/);
  assert.doesNotMatch(cards("fixture.other"), /Power:/);
});

// An exact mapping states nothing about the fact itself, so the overview and the
// lens view decide it by the same rule.
for (const [label, change, readable] of [
  ["an open conflict", (fact) => { fact.conflicts = [{ conflict_id: "conflict:fixture", state: "open" }]; }, false],
  ["a pending source", (fact) => { fact.candidates[0].quality.reasons = ["unknown_pending_normative_source"]; }, false],
  ["a closed conflict", (fact) => { fact.conflicts = [{ conflict_id: "conflict:fixture", state: "resolved" }]; }, true],
]) test(`the overview and the lens view decide alike on an exact mapping with ${label}`, async () => {
  const h = harness(), f = pairOfInverters(), [asset] = f.assets; reportEachRow(f);
  change(asset.snapshot.facts[0]);
  for (const { source } of f.catalog.resources) source.evaluation = clone(asset.evaluation);
  h.pair(f); assert.equal(await h.refresh(), true);
  for (const html of [h.list.innerHTML, h.renderCards(f.catalog, [], { lens: "fixture.lens", facts: asset.snapshot.facts, relations: [] })]) {
    const [first, second] = f.ids.map((id) => cardOf(html, id));
    assert.match(first, readable ? /Power: 12345e-1/ : /Power: withheld/); assert.match(first, /Projection: exact/);
    if (!readable) assert.doesNotMatch(first, /Power: 12345e-1/);
    assert.match(second, /Power: 43215e-1/);
  }
});

test("a group with the action alone is reachable beside the group with the reading", async () => {
  const h = harness(), f = pairOfInverters(), [descriptor] = f.catalog.descriptors; reportEachRow(f);
  groupPage(f, [["reading", "service"], ["controls", "service"]]);
  descriptor.fields = descriptor.fields.filter((field) => field.group === "reading");
  descriptor.diagnostics = [{ id: "diagnostic-controls", label: { default: "Diagnostic of controls" }, kind: "fixture", member_id: "controls", order: 0 }];
  Object.assign(descriptor.views[1], { renderer: "session_controls", field_ids: [], diagnostic_ids: ["diagnostic-controls"] });
  // The host cannot direct the action of the second inverter to it.
  f.catalog.actions = f.catalog.resources.map((row, at) => ({ ...clone(row), id: `publish-${row.resource_id}`, native_member_id: "publish", discoverable: true, enabled: !at, ...(at ? { reason: "native_target_ambiguous" } : {}) }));
  for (const { source } of f.catalog.resources) source.evaluation = clone(f.assets[0].evaluation);
  const cards = async () => { h.pair(f); assert.equal(await h.refresh(), true); return [h.list.innerHTML, h.renderCards(f.catalog, [], { lens: "fixture.lens", facts: f.assets[0].snapshot.facts, relations: [] })]; };
  const actionsOf = (html, id) => [...cardOf(html, `— ${id}<`).matchAll(/Action: ([^<]+)</g)].map(([, action]) => action);
  for (const html of await cards()) {
    // The catalog does not state that the group is bound, so the card does not name it.
    assert.deepEqual(f.ids.map((id) => groupsOf(html, id)), [["reading"], ["reading"]]);
    assert.deepEqual(f.ids.map((id) => actionsOf(html, id)), [[`publish-${f.ids[0]}`], [`publish-${f.ids[1]} (unavailable)`]]);
    assert.match(html, /Power: 12345e-1/); assert.match(html, /Power: 43215e-1/); assert.doesNotMatch(html, /Diagnostic of controls/);
  }
  // A group with the reading that shows the actions itself does not repeat them.
  descriptor.views.push({ ...clone(descriptor.views[1]), id: "own", group: "reading", label: { default: "Own controls" }, diagnostic_ids: [] });
  for (const html of await cards()) assert.equal(actionsOf(html, f.ids[0]).length, 1);
  // Without an action of the row there is nothing to show.
  descriptor.views.pop(); f.catalog.actions = [];
  for (const html of await cards()) assert.deepEqual(actionsOf(html, f.ids[0]), []);
});

test("a card points to retained observations only for the resource that they are of", async () => {
  const h = harness(), f = pairOfInverters(), [asset] = f.assets, [, second] = asset.snapshot.facts;
  const retained_observations = [{ contract: "fixture", removal: "source_retirement", candidate: clone(second.candidates[0]) }];
  for (const { snapshot } of [asset, ...f.catalog.resources.map((row) => row.source)]) Object.assign(snapshot, { retained_observations });
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.deepEqual(f.ids.map((id) => /Retained observations are historical/.test(cardOf(h.list.innerHTML, id))), [false, true]);
});

for (const context of ["domain", "service", "capability"]) test(`M23 contribution fields stay within resource ${context} context`, async () => {
  const h = harness(), f = fixture(1);
  const descriptor = f.catalog.descriptors[0], asset = f.assets[0];
  const field = clone(descriptor.fields[0]);
  field.id = "foreign-power";
  field.label.default = "Foreign power";
  field.ref.id = "fixture.foreign-power";
  if (context === "domain") {
    for (const ref of [field.ref, field.service_ref, field.capability_ref, field.unit_ref]) ref.pack.id = "helianthus.pack.storage";
  } else field[`${context}_ref`].id = `fixture.foreign-${context}`;
  descriptor.fields.push(field);
  descriptor.views[0].field_ids.push(field.id);
  const fact = clone(asset.snapshot.facts[0]);
  fact.key.pack_id = field.ref.pack.id;
  fact.key.fact_id = field.ref.id;
  fact.candidates[0].key = clone(fact.key);
  fact.candidates[0].candidate_id = "candidate:foreign";
  fact.candidates[0].value = { kind: "text", text: "foreign-value" };
  asset.snapshot.facts.push(fact);
  asset.evaluation.facts.push({ ...clone(asset.evaluation.facts[0]), candidate_id: "candidate:foreign" });
  asset.projection.dispositions.push({ ...clone(asset.projection.dispositions[0]), item_id: field.ref.id, source_keys: [clone(fact.key)] });
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: 0e0 unit.watt/);
  assert.doesNotMatch(h.list.innerHTML, /Foreign power|foreign-value/);
});

test("M23 values distinguish zero, false, empty, unknown, withheld and projection loss", async () => {
  const h = harness(), f = fixture();
  candidate(f, 1).value = { kind: "boolean", boolean: false };
  candidate(f, 2).value = { kind: "text", text: "" };
  candidate(f, 3).value = null;
  f.assets[4].projection.dispositions[0].outcome = "withheld";
  candidate(f, 4).value = { kind: "text", text: "must-never-render" };
  const last = f.assets[5];
  candidate(f, 5).value.quantity.number = { coefficient: ((2n ** 53n + 1n) * 10n ** 5n + (123n * 100n + 45n)).toString(), exponent10: -8 };
  last.projection.dispositions[0].outcome = "transformed";
  last.projection.dispositions[0].loss.push({ kind: "precision", description: "synthetic loss", reversible: false });
  last.evaluation.facts[0].freshness = "stale";
  h.pair(f); assert.equal(await h.refresh(), true);
  for (const text of [/Power: 0e0/, /Power: false/, /Power: &lt;empty&gt;/, /Power: unknown/, /Power: withheld/, /synthetic loss/, /historical/]) assert.match(h.list.innerHTML, text);
  assert.ok(h.list.innerHTML.includes(["9007", "1992", "5474", "0993", "1234", "5e-8 unit.watt"].join("")));
  assert.doesNotMatch(h.list.innerHTML, /must-never-render/);
});

for (const sourceKeys of ["present", "empty"]) test(`M23 absent fact preserves projection outcome reason and loss with ${sourceKeys} source keys`, async () => {
  const h = harness(), f = fixture(1), asset = f.assets[0];
  asset.snapshot.facts = [];
  asset.evaluation.facts = [];
  const disposition = asset.projection.dispositions[0];
  disposition.outcome = "withheld";
  disposition.reason = "<synthetic-reason>";
  disposition.loss = [{ kind: "omission", description: "<synthetic-loss>", reversible: false }];
  if (sourceKeys === "empty") disposition.source_keys = [];
  for (const field of ["pack_id", "pack_version", "fact_id"]) {
    const unrelated = clone(disposition);
    unrelated.reason = "unrelated-projection";
    unrelated.source_keys = [clone(f.catalog.resources[0].source.snapshot.facts[0].key)];
    unrelated.source_keys[0][field] = "other";
    asset.projection.dispositions.push(unrelated);
  }
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: unknown/);
  assert.match(h.list.innerHTML, /Projection: withheld; reason=&lt;synthetic-reason&gt;/);
  assert.match(h.list.innerHTML, /&lt;synthetic-loss&gt;/);
  assert.doesNotMatch(h.list.innerHTML, /unrelated-projection|<synthetic-reason>|<synthetic-loss>|Power: 0e0/);
});

test("M23 unavailable asset keeps readable siblings and escapes supplied labels", async () => {
  const h = harness(), f = fixture(2);
  f.assets[0] = { asset_id: f.assets[0].asset_id, selections: [], unavailable_reason: "semantic.read.reason.publication_withheld" };
  f.catalog.descriptors[1].fields[0].label.default = "<script>fixture</script>";
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /publication_withheld/); assert.match(h.list.innerHTML, /0e0 unit.watt/);
  assert.match(h.list.innerHTML, /&lt;script&gt;/); assert.doesNotMatch(h.list.innerHTML, /<script>/);
});

test("M23 read error announces historical retained cards and preserves Refresh focus", async () => {
  const h = harness(); h.pair(); await h.refresh();
  const previous = h.list.innerHTML;
  h.button.focus(); h.queue.push(new Error("synthetic failure"));
  assert.equal(await h.refresh(), false);
  assert.equal(h.list.innerHTML, previous); assert.equal(h.document.activeElement, h.button);
  assert.match(h.notice.textContent, /failed.*historical last valid/);
  assert.equal(h.list.attributes["aria-busy"], "false");
  h.pair(); h.button.handlers.click(); await new Promise(setImmediate);
  assert.match(h.notice.textContent, /loaded/); assert.equal(h.document.activeElement, h.button);
});

test("M23 pending refresh keeps retained fresh-source cards explicitly historical", async () => {
  const h = harness(); h.pair(); assert.equal(await h.refresh(), true);
  const previous = h.list.innerHTML;
  assert.match(previous, /freshness=fresh/);
  h.queue.push(new Error("synthetic failure"));
  assert.equal(await h.refresh(), false);
  assert.match(h.notice.textContent, /historical last valid/);
  let complete;
  h.queue.push(new Promise((resolve) => { complete = resolve; }));
  const pending = h.refresh();
  assert.equal(h.list.innerHTML, previous);
  assert.equal(h.list.attributes["aria-busy"], "true");
  assert.match(h.notice.textContent, /Loading.*historical last valid/);
  complete({ ok: false });
  assert.equal(await pending, false);
  assert.match(h.notice.textContent, /failed.*historical last valid/);
  h.pair(); assert.equal(await h.refresh(), true);
  assert.doesNotMatch(h.notice.textContent, /historical/);
});

for (const failure of ["HTTP", "timeout", "malformed response"]) test(`M23 reattachment retains historical cards after ${failure}`, async () => {
  const h = harness(), f = fixture(1);
  h.pair(f); assert.equal(await h.refresh(), true);
  const previous = h.list.innerHTML;
  // Model DOM replacement so the real render() cannot silently discard cards.
  Object.defineProperty(h.shell, "innerHTML", { set(html) {
    h.list.innerHTML = html.match(/<ul data-role="semantic-list"[^>]*>([\s\S]*?)<\/ul>/)[1];
  } });
  h.shell.endBootstrapLifecycle();
  h.shell.beginBootstrapLifecycle();
  h.shell._portalRead = { snapshot_operation: "semantic_snapshot", unavailable_operations: [] };
  h.shell.render();
  assert.equal(h.list.innerHTML, previous);
  assert.equal(h.shell._semanticHasValid, true);
  let abort;
  if (failure === "HTTP") h.queue.push({ ok: false });
  else if (failure === "malformed response") h.queue.push({ ok: true, json: async () => ({ data: {} }) });
  else h.queue.push(new Promise((resolve, reject) => { abort = () => reject(new Error("synthetic abort")); }));
  const pending = h.refresh();
  if (abort) { h.deadline(); abort(); }
  assert.equal(await pending, false);
  assert.equal(h.list.innerHTML, previous);
  assert.match(h.notice.textContent, /historical last valid/);
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.doesNotMatch(h.notice.textContent, /historical/);
});

test("M23 pending and overlapping reads expose busy state and ignore late completions", async () => {
  const h = harness(); let complete;
  h.queue.push(new Promise((resolve) => { complete = resolve; }));
  const old = h.refresh(); assert.equal(h.list.attributes["aria-busy"], "true");
  assert.match(h.notice.textContent, /Loading/);
  h.pair(); assert.equal(await h.refresh(), true); const previous = h.list.innerHTML;
  complete({ ok: true, json: async () => ({ data: { portalCatalogV1: fixture(1).catalog } }) });
  assert.equal(await old, false); assert.equal(h.list.innerHTML, previous);
  assert.equal(h.list.attributes["aria-busy"], "false"); assert.equal(h.requests[0].signal.aborted, true);
});

test("M23 unavailable operations and unsafe endpoints fail closed without native fallback", async () => {
  for (const configure of [
    (s) => { s._portalRead.unavailable_operations = ["semantic_snapshot"]; },
    (s) => { s._portalRead.unavailable_operations = ["PortalCatalogV1"]; },
    (s) => { s._portalRead = undefined; },
    (s) => { s._semanticGraphqlEndpoint = "//fixture.invalid/graphql"; },
    (s) => { s._semanticGraphqlEndpoint = "/fixture/../graphql"; },
  ]) {
    const h = harness(); configure(h.shell); assert.equal(await h.refresh(), false);
    assert.equal(h.requests.length, 0); assert.match(h.list.innerHTML, /unavailable/);
  }
});

// Each participating identity dimension has its own mutation. Removing that
// production comparison would admit the changed shared source and fail the test.
const sourceMutations = {
  asset_id: (a) => { a.snapshot.asset_id = "asset:other"; },
  snapshot_id: (a) => { a.snapshot.snapshot_id = "snapshot:other"; a.evaluation.snapshot_id = a.projection.snapshot_id = a.snapshot.snapshot_id; },
  binding_id: (a) => { a.snapshot.bindings[0].binding_id = "binding:other"; },
  source_epoch: (a) => { a.snapshot.bindings[0].source_epoch_id = "epoch:other"; },
  driver_generation: (a) => { a.snapshot.bindings[0].driver_generation = (2n ** 53n).toString(); },
  ...Object.fromEntries(["semantic", "identity", "facts", "services", "capabilities"].map((key) => [`revisions.${key}`, (a) => { a.snapshot.revisions[key] = "8"; a.evaluation.revisions[key] = a.projection.revisions[key] = "8"; }])),
  "revisions.structure": (a) => { a.snapshot.revisions.structure = a.evaluation.revisions.structure = a.projection.revisions.structure = "8"; },
};
for (const [field, mutate] of Object.entries(sourceMutations)) test(`M23 source identity mismatch withholds values after bounded retries: ${field}`, async () => {
  const h = harness(), f = fixture(1); mutate(f.assets[0]);
  for (let i = 0; i < 3; i++) h.pair(f);
  assert.equal(await h.refresh(), false); assert.equal(h.requests.length, 6);
  assert.match(h.list.innerHTML, /generation conflict/); assert.doesNotMatch(h.list.innerHTML, /Power:/);
});

test("M23 evaluation drift does not conflict; shared freshness controls withholding", async () => {
  const h = harness(), f = fixture(1);
  f.assets[0].evaluation.evaluation_digest = `sha256:${digest("later evaluation")}`;
  f.assets[0].evaluation.facts[0].freshness = "expired";
  f.assets[0].evaluation.facts[0].effective_availability = "unavailable";
  h.pair(f); assert.equal(await h.refresh(), true); assert.equal(h.requests.length, 2);
  assert.match(h.list.innerHTML, /Power: withheld/); assert.match(h.list.innerHTML, /freshness=expired/);
});

test("M23 mismatch refetches both sources and converges on a matching pair", async () => {
  const h = harness(), changed = fixture(1); sourceMutations.binding_id(changed.assets[0]);
  h.pair(changed); h.pair(fixture(1));
  assert.equal(await h.refresh(), true); assert.equal(h.requests.length, 4); assert.match(h.list.innerHTML, /Power: 0e0/);
});

for (const mismatches of [1, 2]) for (const stage of ["catalog", "shared read"]) {
  for (const failure of ["HTTP", "timeout", "malformed response"]) test(`M23 ${mismatches} mismatches then ${stage} ${failure} retains historical cards`, async () => {
    const h = harness(), valid = fixture(1), changed = fixture(1);
    h.pair(valid); assert.equal(await h.refresh(), true);
    const previous = h.list.innerHTML;
    sourceMutations.binding_id(changed.assets[0]);
    for (let i = 0; i < mismatches; i++) h.pair(changed);
    let complete;
    h.queue.push(new Promise((resolve) => { complete = resolve; }));
    if (stage === "shared read") h.queue.push(failure === "HTTP" ? { ok: false } : { ok: true, json: async () => {
      if (failure === "timeout") { h.deadline(); throw new Error("synthetic timeout"); }
      return { data: {} };
    } });
    const pending = h.refresh();
    // Observe the historical view while the retry's catalog request is pending.
    while (h.requests.length < 2 + mismatches * 2 + 1) await Promise.resolve();
    assert.equal(h.list.innerHTML, previous);
    assert.equal(h.shell._semanticHasValid, true);
    assert.match(h.notice.textContent, /historical last valid/);
    complete(stage === "shared read" ? { ok: true, json: async () => ({ data: { portalCatalogV1: valid.catalog } }) } :
      failure === "HTTP" ? { ok: false } : { ok: true, json: async () => {
        if (failure === "timeout") { h.deadline(); throw new Error("synthetic timeout"); }
        return { data: {} };
      } });
    assert.equal(await pending, false);
    assert.equal(h.list.innerHTML, previous);
    assert.equal(h.shell._semanticHasValid, true);
    assert.match(h.notice.textContent, failure === "timeout" ? /timed out.*historical last valid/ : /failed or unavailable.*historical last valid/);
    h.pair(valid); assert.equal(await h.refresh(), true);
    assert.doesNotMatch(h.notice.textContent, /historical/);
  });
}

test("M23 three confirmed mismatches replace historical cards with a generation conflict", async () => {
  const h = harness(), changed = fixture(1);
  h.pair(); assert.equal(await h.refresh(), true);
  sourceMutations.binding_id(changed.assets[0]);
  for (let i = 0; i < 3; i++) h.pair(changed);
  assert.equal(await h.refresh(), false);
  assert.equal(h.requests.length, 8);
  assert.equal(h.shell._semanticHasValid, false);
  assert.match(h.list.innerHTML, /generation conflict/);
  assert.doesNotMatch(h.list.innerHTML, /Power:|portal-catalog-resource/);
  assert.doesNotMatch(h.notice.textContent, /historical/);
});

for (const field of ["driver_id", "manifest_id", "manifest_version"]) test(`M23 descriptor identity compares ${field}`, async () => {
  const h = harness(), f = fixture(1);
  f.catalog.descriptors[0][field] += ".other";
  h.pair(f); assert.equal(await h.refresh(), false); assert.doesNotMatch(h.list.innerHTML, /Power:/);
});

test("M23 replacement catalog withdraws cards; unsupported view preserves valid siblings", async () => {
  const h = harness(); h.pair(); await h.refresh();
  const f = fixture(2); f.catalog.descriptors[0].views[0].renderer = "unrecognized";
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /unsupported contribution view/); assert.match(h.list.innerHTML, /Power: 0e0/);
  assert.doesNotMatch(h.list.innerHTML, /fixture.driver.5/);
});

for (const scope of ["another resource", "native diagnostics", "same resource"]) test(`M23 admitted timeline for ${scope} preserves supported views in the same descriptor`, async () => {
  const h = harness(), f = fixture(1), descriptor = f.catalog.descriptors[0];
  const view = { ...clone(descriptor.views[0]), id: "timeline", renderer: "timeline", label: { default: "Declared timeline" }, order: -1 };
  if (scope === "another resource") {
    descriptor.groups.push({ id: "other", resource_context: "another-resource", order: -1, label: { default: "Other" } });
    view.group = "other";
  }
  if (scope === "native diagnostics") view.slot = "native_diagnostics";
  descriptor.views.push(view);
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Readings/);
  assert.match(h.list.innerHTML, /Power: 0e0 unit.watt/);
  if (scope === "another resource") assert.doesNotMatch(h.list.innerHTML, /Declared timeline/);
  else assert.match(h.list.innerHTML, /Declared timeline/);
  assert.doesNotMatch(h.list.innerHTML, /unsupported contribution view/);
});

for (const field of ["pack_id", "pack_version", "fact_id", "dimensions"]) test(`M23 projection FactKey includes ${field}`, async () => {
  const h = harness(), f = fixture(1), key = f.assets[0].projection.dispositions[0].source_keys[0];
  key[field] = field === "dimensions" ? [{ id: "fixture.dimension", value: { kind: "boolean", boolean: false } }] : "other";
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: withheld/); assert.doesNotMatch(h.list.innerHTML, /Power: 0e0/);
});

for (const field of ["candidate_id", "revision", "key"]) test(`M23 selected candidate requires exact ${field}`, async () => {
  const h = harness(), f = fixture(1), asset = f.assets[0], selected = candidate(f);
  asset.selections.push({ snapshot_id: asset.snapshot.snapshot_id, revisions: clone(asset.snapshot.revisions), evaluation_digest: asset.evaluation.evaluation_digest, key: clone(selected.key), selected_candidate: selected.candidate_id, candidate_revision: selected.revision });
  if (field === "key") selected.key.dimensions.push({ id: "fixture.dimension", value: { kind: "boolean", boolean: true } });
  else selected[field] = "other";
  h.pair(f); assert.equal(await h.refresh(), true); assert.match(h.list.innerHTML, /Power: withheld/);
});

test("M23 GraphQL errors and malformed shared responses retain previous valid cards", async () => {
  for (const response of [
    { errors: [{ message: "synthetic error" }] },
    { data: { semantic_snapshot: { assets: [] } } },
    { data: { semantic_snapshot: { assets: [{ asset_id: "asset:fixture:0", selections: [], unavailable_reason: "invented" }] } } },
  ]) {
    const h = harness(), f = fixture(1); h.pair(f); await h.refresh(); const previous = h.list.innerHTML;
    h.queue.push({ ok: true, json: async () => ({ data: { portalCatalogV1: f.catalog } }) });
    h.queue.push({ ok: true, json: async () => response });
    assert.equal(await h.refresh(), false); assert.equal(h.list.innerHTML, previous); assert.match(h.notice.textContent, /historical/);
  }
});

for (const code of ["RESOURCE_EXHAUSTED", "CONFLICT"]) test(`M23 structured ${code} shared-read error withholds previous values`, async () => {
  const h = harness(), f = fixture(1); h.pair(f);
  assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: 0e0 unit.watt/);
  h.queue.push({ ok: true, json: async () => ({ data: { portalCatalogV1: f.catalog } }) });
  h.queue.push({ ok: true, json: async () => ({ data: { semantic_snapshot: null }, errors: [{ message: "synthetic read refusal", extensions: { code } }] }) });
  assert.equal(await h.refresh(), false);
  assert.match(h.list.innerHTML, /generation conflict or read limit.*Values withheld/);
  assert.doesNotMatch(h.list.innerHTML, /Power:|portal-catalog-resource/);
  assert.doesNotMatch(h.notice.textContent, /historical/);
  assert.equal(h.shell._semanticHasValid, false);
});

test("M23 disconnect fences a late semantic completion", async () => {
  const h = harness(); let resolve;
  h.queue.push(new Promise((complete) => { resolve = complete; }));
  const pending = h.refresh(); h.shell.endBootstrapLifecycle();
  resolve({ ok: true, json: async () => ({ data: { portalCatalogV1: fixture(1).catalog } }) });
  assert.equal(await pending, false); assert.equal(h.requests.length, 1); assert.equal(h.list.innerHTML, "");
  assert.equal(h.requests[0].signal.aborted, true);
});

for (const field of ["id", "value.kind", "value.boolean"]) test(`M23 dimension identity includes ${field}`, async () => {
  const h = harness(), f = fixture(1), asset = f.assets[0];
  const dimension = { id: "fixture.dimension", value: { kind: "boolean", boolean: false } };
  asset.snapshot.facts[0].key.dimensions = [clone(dimension)];
  candidate(f).key.dimensions = [clone(dimension)];
  const key = asset.projection.dispositions[0].source_keys[0]; key.dimensions = [clone(dimension)];
  if (field === "id") key.dimensions[0].id = "fixture.other";
  if (field === "value.kind") key.dimensions[0].value.kind = "text";
  if (field === "value.boolean") key.dimensions[0].value.boolean = true;
  h.pair(f); assert.equal(await h.refresh(), true); assert.match(h.list.innerHTML, /Power: withheld/);
});

test("M23 exact selected candidate is readable while duplicate selection policies withhold", async () => {
  const f = fixture(1), asset = f.assets[0], selected = candidate(f);
  const selection = { snapshot_id: asset.snapshot.snapshot_id, revisions: clone(asset.snapshot.revisions), evaluation_digest: asset.evaluation.evaluation_digest, key: clone(selected.key), selected_candidate: selected.candidate_id, candidate_revision: selected.revision };
  asset.selections = [selection];
  const h = harness(); h.pair(f); assert.equal(await h.refresh(), true); assert.match(h.list.innerHTML, /Power: 0e0/);
  asset.selections.push(clone(selection)); h.pair(f); assert.equal(await h.refresh(), true); assert.match(h.list.innerHTML, /Power: withheld/);
});

for (const policyField of ["policy_id", "policy_version"]) {
  for (const outcome of ["agreement", "different candidate", "different revision", "foreign binding", "foreign epoch", "foreign generation"]) test(`M23 distinct ${policyField} selections handle ${outcome}`, async () => {
    const h = harness(), f = fixture(1), asset = f.assets[0], selected = candidate(f);
    const selection = { snapshot_id: asset.snapshot.snapshot_id, revisions: clone(asset.snapshot.revisions), evaluation_digest: asset.evaluation.evaluation_digest, key: clone(selected.key), policy_id: "policy:fixture", policy_version: "1", selected_candidate: selected.candidate_id, candidate_revision: selected.revision };
    asset.selections = [selection, { ...clone(selection), [policyField]: "other" }];
    if (outcome === "different candidate") {
      const sibling = clone(selected); sibling.candidate_id = "candidate:other";
      asset.snapshot.facts[0].candidates.push(sibling);
      asset.evaluation.facts.push({ ...clone(asset.evaluation.facts[0]), candidate_id: sibling.candidate_id });
      asset.selections[1].selected_candidate = sibling.candidate_id;
    }
    if (outcome === "different revision") asset.selections[1].candidate_revision = "8";
    if (outcome === "foreign binding") selected.binding_id = "binding:other";
    if (outcome === "foreign epoch") selected.source_epoch_id = "epoch:other";
    if (outcome === "foreign generation") selected.driver_generation = "9007199254740994";
    for (const selections of [asset.selections, [...asset.selections].reverse()]) {
      asset.selections = selections;
      h.pair(f); assert.equal(await h.refresh(), true);
      if (outcome === "agreement") {
        assert.match(h.list.innerHTML, /Power: 0e0 unit.watt/);
        assert.doesNotMatch(h.list.innerHTML, /Power: withheld/);
      } else {
        assert.match(h.list.innerHTML, /Power: withheld/);
        assert.doesNotMatch(h.list.innerHTML, /Power: 0e0/);
      }
    }
  });
}

test("M23 whole-read bound withholds previous values and reports limit", async () => {
  const h = harness(), f = fixture(1); h.pair(f); await h.refresh();
  candidate(f).value = { kind: "text", text: "x".repeat(4 * 1024 * 1024) };
  h.pair(f); assert.equal(await h.refresh(), false);
  assert.match(h.list.innerHTML, /read limit/); assert.doesNotMatch(h.list.innerHTML, /Power:/);
});

test("M23 views remain scoped to their resource context and follow group/view order", async () => {
  const h = harness(), f = fixture(1), descriptor = f.catalog.descriptors[0];
  descriptor.groups.push({ id: "other", resource_context: "another-resource", order: -1, label: { default: "Other" } });
  descriptor.views.push({ ...clone(descriptor.views[0]), id: "other", group: "other", label: { default: "must-never-render" } });
  descriptor.views.push({ ...clone(descriptor.views[0]), id: "first", order: -1, label: { default: "First view" } });
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.doesNotMatch(h.list.innerHTML, /must-never-render/);
  assert.ok(h.list.innerHTML.indexOf("First view") < h.list.innerHTML.indexOf("Readings"));
});

test("M23 semantic timeout announces failure and retains last valid cards", async () => {
  const h = harness(); h.pair(fixture(1)); await h.refresh(); const previous = h.list.innerHTML;
  // Model an aborting fetch while invoking the same deadline callback as the browser.
  let abort;
  h.queue.push(new Promise((resolve, reject) => { abort = () => reject(new Error("synthetic abort")); }));
  const pending = h.refresh();
  h.deadline(); abort();
  assert.equal(await pending, false); assert.equal(h.list.innerHTML, previous);
  assert.match(h.notice.textContent, /timed out.*historical last valid/);
});

for (const [axis, state] of [
  ["qualification", "candidate"], ["qualification", "unknown"], ["qualification", "unsupported"],
  ["qualification", "rejected"], ["promotion", "unpromoted"],
  ["validity", "bad"], ["validity", "unknown"],
]) test(`M23 selected ${axis}=${state} cannot borrow an eligible sibling's projection`, async () => {
  const h = harness(), f = fixture(1), asset = f.assets[0], selected = candidate(f);
  const sibling = clone(selected);
  sibling.candidate_id = "candidate:eligible-sibling";
  asset.snapshot.facts[0].candidates.push(sibling);
  asset.evaluation.facts.push({ ...clone(asset.evaluation.facts[0]), candidate_id: sibling.candidate_id });
  selected.quality[axis] = state;
  selected.value = { kind: "text", text: "audit-only-value" };
  asset.selections = [{ snapshot_id: asset.snapshot.snapshot_id, revisions: clone(asset.snapshot.revisions), evaluation_digest: asset.evaluation.evaluation_digest, key: clone(selected.key), selected_candidate: selected.candidate_id, candidate_revision: selected.revision, presentation_only: true }];
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: withheld/);
  assert.doesNotMatch(h.list.innerHTML, /audit-only-value/);
  assert.match(h.list.innerHTML, new RegExp(`${axis}.*${state}`));
});

test("M23 promoted suspect value retains degraded shared availability", async () => {
  const h = harness(), f = fixture(1);
  candidate(f).quality.validity = "suspect";
  f.assets[0].evaluation.facts[0].effective_availability = "degraded";
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: 0e0 unit.watt/);
  assert.match(h.list.innerHTML, /availability=degraded/);
});

test("M23 cards retain selected provenance, evidence policy and competing fact conflicts", async () => {
  const h = harness(), f = fixture(1), asset = f.assets[0], selected = candidate(f);
  const evidence = { owner: "fixture.owner", kind: "native", digest: `sha256:${digest("synthetic evidence")}`, contract: "fixture.evidence", access: "restricted", redaction: "redacted" };
  Object.assign(selected, {
    binding_id: "binding:fixture", source_epoch_id: "epoch:fixture", driver_generation: "9007199254740993",
    origin: { origin_id: "origin:selected", kind: "driver", source_id: "source:selected", evidence: [clone(evidence)] },
    causal: { correlation_id: "correlation:selected", path: ["source:selected"] },
    times: { received_at: { unix_nanoseconds: "9007199254740993", clock_id: "clock:fixture" } },
    evidence: [evidence], derivation: { algorithm: "fixture.derivation", version: "1", inputs: [{ candidate_id: "candidate:input", candidate_revision: "9" }], evidence: [clone(evidence)] },
  });
  const sibling = clone(selected); sibling.candidate_id = "candidate:competing";
  sibling.value = { kind: "text", text: "unselected-value" };
  asset.snapshot.facts[0].candidates.push(sibling);
  asset.snapshot.facts[0].conflicts = [{ conflict_id: "conflict:fixture", kind: "value", candidates: [selected.candidate_id, sibling.candidate_id], state: "open", evidence: [{ ...clone(evidence), owner: "<fixture-conflict>", access: "authorized", redaction: "metadata_only" }] }];
  asset.selections = [{ snapshot_id: asset.snapshot.snapshot_id, revisions: clone(asset.snapshot.revisions), evaluation_digest: asset.evaluation.evaluation_digest, key: clone(selected.key), selected_candidate: selected.candidate_id, candidate_revision: selected.revision }];
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: 0e0 unit.watt/);
  for (const text of ["Provenance:", "binding:fixture", "epoch:fixture", "9007199254740993", "source:selected", "origin:selected", "correlation:selected", "received_at", "fixture.derivation", "candidate:input", "Evidence:", evidence.digest, "fixture.owner", "fixture.evidence", "restricted", "redacted", "Conflicts:", "conflict:fixture", "candidate:competing", "value", "open", "authorized", "metadata_only", "&lt;fixture-conflict&gt;"]) assert.ok(h.list.innerHTML.includes(text), text);
  const evidenceRow = h.list.innerHTML.match(/<p>Evidence: ([\s\S]*?)<\/p>/)[1];
  for (const text of [evidence.owner, evidence.kind, evidence.digest, evidence.contract, evidence.access, evidence.redaction]) assert.ok(evidenceRow.includes(text), text);
  const conflictRow = h.list.innerHTML.match(/<p>Conflicts: ([\s\S]*?)<\/p>/)[1];
  for (const text of ["conflict:fixture", selected.candidate_id, sibling.candidate_id, "authorized", "metadata_only"]) assert.ok(conflictRow.includes(text), text);
  assert.doesNotMatch(h.list.innerHTML, /unselected-value|<fixture-conflict>/);
  assert.equal(h.requests.length, 2);
  asset.projection.dispositions[0].outcome = "withheld";
  h.pair(f); assert.equal(await h.refresh(), true);
  assert.match(h.list.innerHTML, /Power: withheld/);
  assert.match(h.list.innerHTML, /Provenance:.*source:selected/);
  assert.match(h.list.innerHTML, /Evidence:.*restricted/);
  assert.match(h.list.innerHTML, /Conflicts:.*candidate:competing/);
});

for (const field of ["binding_id", "source_epoch_id", "driver_generation"]) {
  for (const choice of ["default", "explicit selection", "default with matching sibling"]) test(`M23 candidate source ${field} must match resource through ${choice}`, async () => {
    const h = harness(), f = fixture(1), asset = f.assets[0], foreign = candidate(f);
    const matching = clone(foreign);
    matching.candidate_id = "candidate:matching";
    foreign[field] = field === "driver_generation" ? "9007199254740994" : "other-source";
    foreign.value = { kind: "text", text: "foreign-source-value" };
    if (choice !== "default") {
      asset.snapshot.facts[0].candidates.push(matching);
      asset.evaluation.facts.push({ ...clone(asset.evaluation.facts[0]), candidate_id: matching.candidate_id });
    }
    if (choice === "explicit selection") asset.selections = [{ snapshot_id: asset.snapshot.snapshot_id, revisions: clone(asset.snapshot.revisions), evaluation_digest: asset.evaluation.evaluation_digest, key: clone(foreign.key), selected_candidate: foreign.candidate_id, candidate_revision: foreign.revision }];
    h.pair(f); assert.equal(await h.refresh(), true);
    assert.doesNotMatch(h.list.innerHTML, /foreign-source-value/);
    if (choice === "default with matching sibling") assert.match(h.list.innerHTML, /Power: 0e0 unit.watt/);
    else assert.match(h.list.innerHTML, /Power: withheld/);
  });
}

function repeatViews(f, count) {
  const descriptor = f.catalog.descriptors[0], view = descriptor.views[0];
  descriptor.views = Array.from({ length: count }, (_, order) => ({ ...clone(view), id: `view:${order}`, order }));
}

test("M23 semantic expansion fits the node budget at its boundary", async () => {
  const h = harness(), f = fixture(1);
  repeatViews(f, 36);
  h.pair(f); assert.equal(await h.refresh(), true);
  // Each card has three nodes; each view has seven paragraph/text pairs.
  assert.equal((h.list.innerHTML.match(/<p>/g) || []).length, 252);
});

test("the overview shows one card at a time when two that fit alone exceed the node budget together", async () => {
  const h = harness(), f = pairOfInverters(["1001", "1011", "1021"], ["first", "second", "third"].map((id) => `resource:inverter:${id}`));
  repeatViews(f, 36);
  const shown = () => [...h.list.innerHTML.matchAll(/— (resource:inverter:\w+)</g)].map(([, id]) => id);
  const press = async (button) => { h.pair(f); button.handlers.click(); await new Promise(setImmediate); };
  h.pair(f); assert.equal(await h.refresh(), true);
  for (const [at, id] of f.ids.entries()) {
    if (at) await press(h.next);
    assert.deepEqual(shown(), [id]);
    assert.equal((h.list.innerHTML.match(/<p>/g) || []).length, 252);
    assert.match(h.notice.textContent, new RegExp(`Contributions ${at + 1}-${at + 1} of 3\\.`));
    assert.deepEqual([h.previous.hidden, h.next.hidden, h.previous.disabled, h.next.disabled], [false, false, at === 0, at === 2]);
  }
  await press(h.previous);
  assert.deepEqual(shown(), [f.ids[1]]);
});

// The card of the resource at the given place has 64 readings and exceeds the node
// budget alone.
for (const [label, count, large] of [["the first card", 2, 0], ["the first card of a later part", 18, 16], ["the last card", 2, 1]]) {
  test(`the overview keeps the cards beside ${label} in reach when it exceeds the node budget alone`, async () => {
    const readings = Array.from({ length: count }, (_, at) => String(1001 + at * 10));
    const h = harness(), f = pairOfInverters(readings, readings.map((_, at) => `resource:inverter:${String(at).padStart(2, "0")}`)), [asset] = f.assets;
    asset.snapshot.facts.push(...Array.from({ length: 63 }, () => clone(asset.snapshot.facts[large])));
    const press = async (button) => { h.pair(f); button.handlers.click(); await new Promise(setImmediate); };
    const at = (place) => {
      assert.match(h.notice.textContent, new RegExp(`Contributions ${place + 1}-${place + 1} of ${count}\\.`));
      assert.deepEqual([h.previous.hidden, h.next.hidden, h.previous.disabled, h.next.disabled], [false, false, place === 0, place === count - 1]);
      if (place === large) {
        assert.equal(h.list.innerHTML, `<li>The contribution of ${f.ids[place]} is unavailable. Its card exceeds the display limit.</li>`);
        assert.match(h.notice.textContent, /Semantic contribution unavailable\./);
        assert.doesNotMatch(h.notice.textContent, /loaded|historical/);
      } else {
        assert.match(cardOf(h.list.innerHTML, f.ids[place]), new RegExp(`Power: ${readings[place]}e-1`));
        assert.match(h.notice.textContent, /Semantic contributions loaded\./);
      }
    };
    h.pair(f); assert.equal(await h.refresh(), large !== 0);
    if (large === 16) {
      assert.match(h.notice.textContent, /Contributions 1-16 of 18\./);
      await press(h.next);
    } else {
      at(0);
      if (large) await press(h.next);
    }
    at(large);
    // A refresh stays at the card, and a failed one claims no earlier cards.
    h.pair(f); assert.equal(await h.refresh(), false); at(large);
    h.queue.push(new Error("offline")); assert.equal(await h.refresh(), false);
    assert.doesNotMatch(h.notice.textContent, /historical/);
    if (large + 1 < count) { await press(h.next); at(large + 1); await press(h.previous); at(large); }
    if (large) { await press(h.previous); at(large - 1); }
  });
}

test("the overview refuses a card with another error and shows no notice in its place", async () => {
  const h = harness(), f = pairOfInverters();
  h.pair(f); assert.equal(await h.refresh(), true);
  const previous = h.list.innerHTML;
  candidate(f).evidence = [{ owner: "x".repeat(256 * 1024) }];
  repeatViews(f, 36);
  h.pair(f); assert.equal(await h.refresh(), false);
  assert.equal(h.list.innerHTML, previous);
  assert.match(h.notice.textContent, /historical last valid/);
});

for (const shape of ["repeated views", "repeated fields", "many facts", "many projections", "many diagnostics", "multiple resources"]) {
  test(`M23 semantic expansion rejects ${shape} beyond the node budget`, async () => {
    const h = harness(), f = fixture(shape === "multiple resources" ? 2 : 1);
    const descriptor = f.catalog.descriptors[0], asset = f.assets[0];
    if (shape === "repeated views") repeatViews(f, 37);
    if (shape === "repeated fields") {
      descriptor.fields = Array.from({ length: 512 }, (_, order) => ({ ...clone(descriptor.fields[0]), id: `field:${order}`, order }));
      descriptor.views[0].field_ids = descriptor.fields.map((field) => field.id);
      repeatViews(f, 64);
    }
    if (shape === "many facts") asset.snapshot.facts = Array.from({ length: 64 }, () => clone(asset.snapshot.facts[0]));
    if (shape === "many projections") asset.projection.dispositions = Array.from({ length: 256 }, () => clone(asset.projection.dispositions[0]));
    if (shape === "many diagnostics") {
      descriptor.diagnostics = Array.from({ length: 64 }, (_, order) => ({ id: `diagnostic:${order}`, label: { default: "Diagnostic" }, kind: "fixture", member_id: "fixture", order }));
      descriptor.views[0].diagnostic_ids = descriptor.diagnostics.map((row) => row.id);
      repeatViews(f, 4);
    }
    if (shape === "multiple resources") {
      repeatViews(f, 37);
      f.catalog.descriptors[1].views = clone(descriptor.views);
    }
    assert.ok(JSON.stringify(f).length < 4 * 1024 * 1024);
    h.pair(f); assert.equal(await h.refresh(), false);
    assert.equal(h.shell._semanticHasValid, undefined);
    assert.doesNotMatch(h.list.innerHTML, /portal-catalog-resource|Power:|Quality:|Provenance:/);
    assert.match(h.notice.textContent, /unavailable/i);
  });
}

test("M23 oversized semantic expansion retains historical cards", async () => {
  const h = harness(), f = fixture(1);
  h.pair(f); assert.equal(await h.refresh(), true);
  const previous = h.list.innerHTML;
  repeatViews(f, 37);
  h.pair(f); assert.equal(await h.refresh(), false);
  assert.equal(h.list.innerHTML, previous);
  assert.match(h.notice.textContent, /historical last valid/);
});

test("M23 semantic budget is checked before value and audit row formatting", () => {
  const h = harness(), f = fixture(1);
  repeatViews(f, 37);
  let formatted = 0;
  Object.defineProperty(candidate(f), "value", { get() { formatted++; return { kind: "text", text: "value" }; } });
  Object.defineProperty(candidate(f), "evidence", { get() { formatted++; return []; } });
  assert.throws(() => h.renderCards(f.catalog, f.assets), /semantic render node budget exceeded/);
  assert.equal(formatted, 0);
});

for (const record of ["value", "provenance", "evidence", "conflicts", "loss"]) {
  test(`M23 semantic text budget rejects repeated ${record} below the input and node limits`, async () => {
    const h = harness(), f = fixture(1), asset = f.assets[0];
    h.pair(f); assert.equal(await h.refresh(), true);
    const previous = h.list.innerHTML;
    const large = "<&界".repeat(16 * 1024);
    if (record === "value") candidate(f).value = { kind: "text", text: large };
    if (record === "provenance") candidate(f).origin = { origin_id: large };
    if (record === "evidence") candidate(f).evidence = [{ owner: large }];
    if (record === "conflicts") asset.snapshot.facts[0].conflicts = [{ conflict_id: large }];
    if (record === "loss") asset.projection.dispositions[0].loss = [{ reason: large }];
    repeatViews(f, 36);
    assert.ok(Buffer.byteLength(JSON.stringify(f)) < 4 * 1024 * 1024);
    h.pair(f); assert.equal(await h.refresh(), false);
    assert.equal(h.list.innerHTML, previous);
    assert.match(h.notice.textContent, /historical last valid/);
    const initial = harness();
    initial.pair(f); assert.equal(await initial.refresh(), false);
    assert.doesNotMatch(initial.list.innerHTML, /portal-catalog-resource|Power:|Provenance:/);
  });
}

test("M23 semantic HTML byte budget includes escaping and UTF-8 at its boundary", () => {
  const h = harness(), f = fixture(1), limit = 4 * 1024 * 1024;
  candidate(f).value = { kind: "text", text: `界<&>"'` };
  const remaining = limit - Buffer.byteLength(h.renderCards(f.catalog, f.assets));
  candidate(f).value.text += "x".repeat(remaining);
  assert.equal(Buffer.byteLength(h.renderCards(f.catalog, f.assets)), limit);
  candidate(f).value.text += "x";
  assert.throws(() => h.renderCards(f.catalog, f.assets), /semantic render byte budget exceeded/);
});

test("M23 semantic byte budget is shared across resources and stops formatting on overflow", () => {
  const h = harness(), f = fixture(2);
  candidate(f).value = { kind: "text", text: "x".repeat(2 * 1024 * 1024) };
  candidate(f, 1).value = clone(candidate(f).value);
  let formatted = 0;
  Object.defineProperty(candidate(f, 1), "evidence", { get() { formatted++; return []; } });
  assert.throws(() => h.renderCards(f.catalog, f.assets), /semantic render byte budget exceeded/);
  assert.equal(formatted, 0);
});

test("M23 more than 64 admitted pages do not withdraw the cards of the shown resources", async () => {
  const h = harness(), f = fixture(65);
  f.catalog.resources = f.catalog.resources.slice(-1);
  f.assets = f.assets.slice(-1);
  h.pair(f);
  assert.equal(await h.refresh(), true);
  assert.equal((h.list.innerHTML.match(/class="portal-catalog-resource"/g) || []).length, 1);
  assert.match(h.list.innerHTML, /fixture.driver.64\/portal.fixture.64@1.0.0/);
});
