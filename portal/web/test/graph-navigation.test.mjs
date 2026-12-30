import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { catalog, charger, digest, graphHarness, relation, servedCatalog, servedContribution, servedGraphPage, servedLens, servedPortalCatalog, servedTraversal, station } from "./graph-fixture.mjs";

test("catalog lists installation, lens and plane navigation and renders lens resources in served order", async () => {
  const { context, node } = graphHarness();
  const nav = node(), chosen = [];
  context.renderPortalGraphNavigation(nav, catalog, (...args) => chosen.push(args));
  assert.deepEqual(nav.children.map((el) => el.textContent), ["Installation tree", "fixture.lens", "fixture.plane"]);
  for (const button of nav.children) button.click();
  assert.deepEqual(chosen, [["installation", undefined], ["lens", "fixture.lens"], ["plane", "fixture.plane"]]);
  const calls = [];
  const make = (id) => ({ asset_id: "asset:fixture", resource: { resource_id: id }, depth: 0 });
  const pages = [
    { lens: "fixture.lens", catalog: "catalog", cut: { cut_id: "cut", completeness: "partial", members: [] }, resources: [make("resource:extra")], next_page: "cursor" },
    { catalog: "catalog", cut: { cut_id: "cut", completeness: "partial", members: [] }, resources: [make("resource:site")], relations: [relation], services: [{ resource: "resource:extra", instance_id: "fixture.service" }], capabilities: [{ service_instance: "fixture.service", definition: { id: "fixture.capability" } }] },
  ];
  const result = await context.readPortalGraphView((field, args) => { calls.push([field, args]); return pages.shift(); }, catalog, "lens", "fixture.lens");
  assert.equal(calls[0][0], "semantic_lens");
  assert.equal(calls[0][1].entry.kind, "lens_roots");
  assert.equal(calls[0][1].depth, 7);
  assert.equal(calls[1][1].cut_id, "cut");
  assert.equal(calls[1][1].page_token, "cursor");
  const out = node();
  context.renderPortalGraphView(out, catalog, result, "lens", "fixture.lens", undefined, () => {});
  assert.match(out.text, /Partial.*Resource tree resource:extra resource:site.*Capability tree resource:extra fixture.capability.*current/);
});

test("a lens view shows the contributions of 33 resources in parts", () => {
  const { context, node } = graphHarness("../src/app.js", { TextEncoder });
  const portal = servedContribution(), [row] = portal.resources, asset = row.source.asset_id;
  const ids = Array.from({ length: 33 }, (_, at) => `resource:charger:${String(at).padStart(2, "0")}`);
  portal.resources = ids.map((resource_id) => ({ ...row, resource_id }));
  const result = { lens: "lens.energy_flow", cut: { cut_id: row.source.revision, members: [{ asset_id: asset, snapshot_id: row.source.snapshot_id }] }, relations: [], services: [], capabilities: [], facts: [],
    resources: ids.map((resource_id) => ({ asset_id: asset, depth: 0, resource: { resource_id } })) };
  const out = node();
  context.renderPortalGraphView(out, servedCatalog(), result, "lens", "lens.energy_flow", portal, () => {});
  const [range, cards, previous, next] = out.children[0].children.slice(-4);
  const shown = () => [...cards.innerHTML.matchAll(/— (resource:charger:\d+)</g)].map(([, id]) => id);
  const parts = [[0, 16], [16, 32], [32, 33]];
  for (const [at, [from, to]] of parts.entries()) {
    if (at) next.click();
    assert.deepEqual(shown(), ids.slice(from, to));
    assert.equal(range.textContent, `Contributions ${from + 1}-${to} of 33.`);
    assert.deepEqual([previous.disabled, next.disabled], [at === 0, at === 2]);
  }
  previous.click();
  assert.deepEqual(shown(), ids.slice(16, 32));
});

test("a lens view halves a part whose cards exceed the node budget", () => {
  const { context, node } = graphHarness("../src/app.js", { TextEncoder });
  const portal = servedContribution(), [row] = portal.resources, asset = row.source.asset_id, [descriptor] = portal.descriptors;
  const [view] = descriptor.views;
  descriptor.views = Array.from({ length: 24 }, (_, order) => ({ ...view, id: `view-${order}`, order, field_ids: [], lens: "lens.energy_flow", slot: "lens" }));
  const ids = Array.from({ length: 17 }, (_, at) => `resource:charger:${String(at).padStart(2, "0")}`);
  portal.resources = ids.map((resource_id) => ({ ...row, resource_id }));
  const result = { lens: "lens.energy_flow", cut: { cut_id: row.source.revision, members: [{ asset_id: asset, snapshot_id: row.source.snapshot_id }] }, relations: [], services: [], capabilities: [], facts: [],
    resources: ids.map((resource_id) => ({ asset_id: asset, depth: 0, resource: { resource_id } })) };
  const out = node();
  context.renderPortalGraphView(out, servedCatalog(), result, "lens", "lens.energy_flow", portal, () => {});
  const [range, cards, previous, next] = out.children[0].children.slice(-4);
  const seen = [];
  for (;;) {
    seen.push(...[...cards.innerHTML.matchAll(/— (resource:charger:\d+)</g)].map(([, id]) => id));
    assert.match(range.textContent, /^Contributions \d+-\d+ of 17\.$/);
    if (next.disabled) break;
    next.click();
  }
  assert.deepEqual(seen, ids);
  assert.equal(previous.disabled, false);
});

test("a lens view shows one card at a time when two that fit alone exceed the node budget together", () => {
  const { context, node } = graphHarness("../src/app.js", { TextEncoder });
  const portal = servedContribution(), [row] = portal.resources, asset = row.source.asset_id, [descriptor] = portal.descriptors;
  const [view] = descriptor.views;
  const ids = ["resource:charger:a", "resource:charger:b"];
  portal.resources = ids.map((resource_id) => ({ ...row, resource_id }));
  const result = { lens: "lens.energy_flow", cut: { cut_id: row.source.revision, members: [{ asset_id: asset, snapshot_id: row.source.snapshot_id }] }, relations: [], services: [], capabilities: [], facts: [],
    resources: ids.map((resource_id) => ({ asset_id: asset, depth: 0, resource: { resource_id } })) };
  const open = (count) => {
    descriptor.views = Array.from({ length: count }, (_, order) => ({ ...view, id: `view-${order}`, order, field_ids: [], lens: "lens.energy_flow", slot: "lens" }));
    const out = node();
    context.renderPortalGraphView(out, servedCatalog(), result, "lens", "lens.energy_flow", portal, () => {});
    return out.children[0].children.slice(-4);
  };
  // A card has three nodes, and each view of it adds an equal number.
  const shownRows = (cards) => (cards.innerHTML.match(/<p>/g) || []).length;
  const perView = 2 * shownRows(open(1).at(-1)) / ids.length, most = Math.floor((512 - 3) / perView);
  const [range, cards, previous, next] = open(most);
  const shown = () => [...cards.innerHTML.matchAll(/— (resource:charger:\w+)</g)].map(([, id]) => id);
  assert.deepEqual(shown(), [ids[0]]);
  assert.equal(range.textContent, "Contributions 1-1 of 2.");
  assert.deepEqual([previous.disabled, next.disabled], [true, false]);
  next.click();
  assert.deepEqual(shown(), [ids[1]]);
  assert.equal(range.textContent, "Contributions 2-2 of 2.");
  assert.deepEqual([previous.disabled, next.disabled], [false, true]);
  previous.click();
  assert.deepEqual(shown(), [ids[0]]);
  // A card that exceeds the budget alone is still refused.
  assert.throws(() => open(most + 1), /semantic render node budget exceeded/);
});

// The card of the resource at the given place has 64 readings and exceeds the node
// budget alone.
for (const [label, count, large, before] of [["the first card", 2, 0, 0], ["the first card of a later part", 18, 16, 16], ["the last card", 2, 1, 1]]) {
  test(`a lens view keeps the cards beside ${label} in reach when it exceeds the node budget alone`, () => {
    const { context, node } = graphHarness("../src/app.js", { TextEncoder });
    const portal = servedContribution(), [row] = portal.resources, asset = row.source.asset_id, [fact] = servedLens()[1].facts;
    const ids = Array.from({ length: count }, (_, at) => `resource:charger:${String(at).padStart(2, "0")}`);
    portal.resources = ids.map((resource_id) => ({ ...row, resource_id }));
    const reading = (subject, at) => {
      const own = structuredClone({ ...fact, subject });
      own.candidates[0].value.quantity.number.coefficient = String(1001 + at);
      return own;
    };
    const result = { lens: "lens.energy_flow", cut: { cut_id: row.source.revision, members: [{ asset_id: asset, snapshot_id: row.source.snapshot_id }] }, relations: [], services: [], capabilities: [],
      facts: ids.flatMap((id, at) => Array.from({ length: at === large ? 64 : 1 }, () => reading(id, at))),
      resources: ids.map((resource_id) => ({ asset_id: asset, depth: 0, resource: { resource_id } })) };
    const out = node();
    context.renderPortalGraphView(out, servedCatalog(), result, "lens", "lens.energy_flow", portal, () => {});
    const [range, cards, previous, next] = out.children[0].children.slice(-4);
    const at = (place) => {
      assert.equal(range.textContent, `Contributions ${place + 1}-${place + 1} of ${count}.`);
      assert.deepEqual([previous.disabled, next.disabled], [place === 0, place === count - 1]);
      if (place === large) {
        assert.equal(cards.innerHTML, `<li>The contribution of ${ids[place]} is unavailable. Its card exceeds the display limit.</li>`);
      } else {
        assert.match(cards.innerHTML, new RegExp(`— ${ids[place]}<.*Power: ${1001 + place}e0`));
        assert.doesNotMatch(cards.innerHTML, /unavailable\./);
      }
    };
    if (before === 16) {
      assert.equal(range.textContent, `Contributions 1-16 of ${count}.`);
      assert.match(cards.innerHTML, /Power: 1016e0/);
      next.click();
    } else {
      at(0);
      if (large) next.click();
    }
    at(large);
    if (large + 1 < count) { next.click(); at(large + 1); previous.click(); at(large); }
    if (large) { previous.click(); at(large - 1); }
  });
}

test("a lens view propagates another error of a card and shows no notice for it", () => {
  const { context, node } = graphHarness("../src/app.js", { TextEncoder });
  const portal = servedContribution(), [row] = portal.resources;
  const ids = ["resource:charger:a", "resource:charger:b"];
  portal.resources = ids.map((resource_id) => ({ ...row, resource_id }));
  const [fact] = servedLens()[1].facts;
  fact.candidates[0].value = { kind: "text", text: "x".repeat(4 * 1024 * 1024) };
  const result = { lens: "lens.energy_flow", cut: { cut_id: row.source.revision, members: [{ asset_id: row.source.asset_id, snapshot_id: row.source.snapshot_id }] }, relations: [], services: [], capabilities: [],
    facts: [{ ...fact, subject: ids[0] }], resources: ids.map((resource_id) => ({ asset_id: row.source.asset_id, depth: 0, resource: { resource_id } })) };
  const out = node();
  assert.throws(() => context.renderPortalGraphView(out, servedCatalog(), result, "lens", "lens.energy_flow", portal, () => {}), /semantic render byte budget exceeded/);
  assert.equal(out.children.length, 0);
});

test("installation tree nests only qualified coherent reached resources", () => {
  const { context, node } = graphHarness();
  const out = node();
  context.renderPortalGraphView(out, catalog, { resources: [
    { resource_id: "resource:site", depth: 0 }, { resource_id: "resource:extra", depth: 1 }, { resource_id: "resource:candidate", depth: 1 },
  ], relations: [relation, { ...relation, to: "resource:candidate", state: "candidate" }] }, "installation", undefined, undefined, () => {});
  const tree = out.children[0].children[1];
  assert.equal(tree.children.length, 2);
  assert.match(tree.children[0].text, /resource:site resource:extra/);
  assert.equal(tree.children[1].text, "resource:candidate");
  assert.match(out.text, /resource:site \/ resource:candidate.*candidate/);
});

const answer = (field, record) => ({ data: { [field]: JSON.stringify(record) } });
const reply = (body, ok = true) => ({ ok, status: ok ? 200 : 503, json: async () => body });

// The served page over a scripted gateway. `answers` returns the response of
// one field and page; the page's own query text is recorded. The catalog endpoint
// serves the admitted catalog, and only a page that has one may read it.
async function openPage(answers) {
  const queries = [];
  const page = servedGraphPage(async (url, init) => {
    const { query, operationName } = JSON.parse(init.body);
    if (operationName === "PortalCatalogV1") {
      assert.equal(url, "/catalog");
      assert.ok(page.shell._admittedPortalCatalog, "a page without an admitted catalog reads none");
      return reply({ data: { portalCatalogV1: servedPortalCatalog(page.shell._admittedPortalCatalog) } });
    }
    assert.equal(url, "/graphql");
    assert.equal(operationName, "PortalGraph");
    queries.push(query);
    return answers(query.match(/^query PortalGraph \{ (\w+)/)[1], query);
  });
  const settle = async () => {
    for (let turn = 0; page.view.attributes["aria-busy"] === "true"; turn += 1) {
      assert.ok(turn < 1000, "the graph view stays busy");
      await new Promise(setImmediate);
    }
  };
  page.shell._portalCatalogEndpoint = "/catalog";
  const find = (root, label) => root.tag === "button" && root.textContent === label ? root : root.children.map((child) => find(child, label)).find(Boolean);
  await page.shell.refreshSemanticGraph();
  return { ...page, queries, open: async (label, root = page.nav) => { find(root, label).click(); await settle(); } };
}

const secondPage = (query) => Number(query.includes('page_token:"pt1.second"'));
const gateway = (field, query) => {
  if (field === "semantic_element_catalog") return reply(answer(field, servedCatalog()));
  if (field === "semantic_lens") return reply(answer(field, servedLens(query.match(/lens:"([^"]+)"/)[1])[secondPage(query)]));
  const resource = query.match(/resource:"([^"]+)"/)?.[1];
  return reply(answer(field, servedTraversal(resource ? { kind: "resource", resource } : { kind: "sites" })[secondPage(query)]));
};

// The charger is bound by the action of a group without a lens. Its page also has
// a group with the reading, and that group names the electrical lens.
function actionContribution(readingLens = "lens.electrical") {
  const portal = servedContribution(), [row] = portal.resources, [descriptor] = portal.descriptors, [view] = descriptor.views;
  row.source.projection.manifest = { lens: "lens.energy_flow" };
  descriptor.groups = [{ id: "summary", order: 0, resource_context: "evse" }, { id: "controls", order: 1, resource_context: "evse" }];
  // The second view of the reading has no lens of its own, so the report places it.
  descriptor.views = [{ ...view, lens: readingLens }, { ...view, id: "report", order: 1, lens: "" },
    { ...view, id: "controls", group: "controls", label: { default: "Controls" }, renderer: "session_controls", lens: "", field_ids: [] }];
  portal.actions = [{ ...structuredClone(row), id: "allocate", native_member_id: "allocate", discoverable: true, enabled: true }];
  return portal;
}

// A lens read of members goes outwards from the lens roots, at the cut of the rows.
async function openLensView(portal, members, lens = "lens.energy_flow") {
  const page = await openPage((field, query) => {
    if (field !== "semantic_lens" || !query.includes('direction:"outgoing"')) return gateway(field, query);
    const id = query.match(/lens:"([^"]+)"/)[1];
    if (!members[id]) return reply({ errors: [{ message: "lens refused" }] });
    const [first] = servedLens(id);
    delete first.next_page;
    return reply(answer(field, { ...first, relations: [],
      resources: members[id].map((resource_id) => ({ ...first.resources[0], resource: { ...first.resources[0].resource, resource_id } })) }));
  });
  page.shell._admittedPortalCatalog = portal;
  await page.open(lens);
  const cards = page.view.children[0].children.map((child) => child.innerHTML ?? "").join("");
  return { ...page, cards, reads: page.queries.filter((query) => query.includes('direction:"outgoing"')) };
}

test("a lens view shows the group that binds the row and not the one whose lens excludes it", async () => {
  // The electrical lens holds the station and not the charger.
  const outside = await openLensView(actionContribution(), { "lens.electrical": [station] });
  assert.equal(outside.notice.textContent, "");
  assert.match(outside.cards, /Controls<.*Action: allocate/);
  assert.doesNotMatch(outside.cards, /Readings|Power/);
  assert.deepEqual(outside.reads, [`query PortalGraph { semantic_lens(lens:"lens.electrical",entry:{kind:"lens_roots",lens:"lens.electrical"},direction:"outgoing",depth:0,page_size:4096,cut_id:"${digest("cut")}") }`]);
  // The view of the lens itself reaches the charger in both directions. That does
  // not make the charger a member.
  const electrical = await openLensView(actionContribution(), { "lens.electrical": [station] }, "lens.electrical");
  assert.match(electrical.view.text, new RegExp(charger));
  assert.doesNotMatch(electrical.cards, /Readings|Power/);
  // A member is bound by the reading.
  const inside = await openLensView(actionContribution(), { "lens.electrical": [station, charger] });
  assert.match(inside.cards, /Readings<.*Power: 0e0 unit.watt/);
  assert.doesNotMatch(inside.cards, /Controls/);
});

test("a lens view names no group when the lens of the reading is refused or unknown", async () => {
  for (const lens of ["lens.electrical", "lens.missing"]) {
    const page = await openLensView(actionContribution(lens), {});
    assert.equal(page.notice.textContent, "");
    assert.match(page.cards, new RegExp(`fixture.driver/portal.fixture@1.0.0 — ${charger}`));
    assert.doesNotMatch(page.cards, /Readings|Power|Controls/);
  }
  // A refused lens does not withhold the evidence of the other one.
  const portal = actionContribution("lens.missing");
  portal.descriptors[0].views[1].lens = "lens.electrical";
  portal.descriptors[0].views.push({ ...portal.descriptors[0].views[0], id: "flow", order: 2, lens: "lens.energy_flow" });
  const member = await openLensView(portal, { "lens.electrical": [station, charger] });
  assert.match(member.cards, /Power: 0e0 unit.watt/);
});

test("a row whose groups name one lens needs no lens read", async () => {
  const portal = actionContribution("lens.energy_flow");
  portal.descriptors[0].groups.pop();
  const page = await openLensView(portal, {});
  assert.match(page.cards, /Power: 0e0 unit.watt/);
  assert.deepEqual(page.reads, []);
});

// movingPage serves a host whose other asset publishes, so its cuts differ while the
// snapshot of the charger is the same in all of them. newest is the cut of a lens
// read that names none, and catalogs are the cuts of the catalog reads in turn; a
// null is a refused read. The charger is in the electrical lens, and so bound by its
// reading, only at the cuts of members. Its report maps the reading only there.
// change edits a catalog; its second argument is 0 for the admitted catalog and
// then the number of the catalog read.
async function movingPage({ admitted = "first", newest, catalogs, members, retained = [newest], rows = 1, change = (portal) => portal }) {
  const portalAt = (label) => {
    const portal = actionContribution(), [row] = portal.resources;
    row.source.projection.dispositions[0].outcome = members.includes(label) ? "exact" : "withheld";
    for (const { source } of [row, ...portal.actions]) source.revision = digest(label);
    portal.actions[0].id = `allocate-${label}`;
    if (rows > 1) portal.resources = Array.from({ length: rows }, (_, at) => ({ ...structuredClone(row), resource_id: at ? `${charger}:${at}` : charger }));
    return servedPortalCatalog(portal);
  };
  const reads = [], served = [...catalogs];
  let catalogReads = 0;
  const page = servedGraphPage(async (url, init) => {
    const { query, operationName } = JSON.parse(init.body);
    if (operationName === "PortalCatalogV1") {
      assert.equal(url, "/catalog");
      const label = served.shift();
      catalogReads += 1;
      reads.push(`catalog ${label}`);
      return label ? reply({ data: { portalCatalogV1: change(portalAt(label), catalogReads) } }) : reply({ errors: [{ message: "refused" }] });
    }
    const field = query.match(/^query PortalGraph \{ (\w+)/)[1];
    if (field !== "semantic_lens") return gateway(field, query);
    const id = query.match(/lens:"([^"]+)"/)[1], outgoing = query.includes('direction:"outgoing"');
    const named = query.match(/cut_id:"([^"]+)"/)?.[1], label = named ? retained.find((entry) => digest(entry) === named) : newest;
    reads.push(`${outgoing ? "members" : "lens"} ${named ? label ?? "gone" : "newest"}${secondPage(query) ? " next" : ""}`);
    if (!label) return reply({ errors: [{ message: "cut is not retained" }] });
    const record = servedLens(id)[secondPage(query)];
    record.cut.cut_id = digest(label);
    if (outgoing) return reply(answer(field, { ...record, next_page: undefined, relations: [], resources: [{ ...record.resources[0], resource: { ...record.resources[0].resource, resource_id: members.includes(label) ? charger : station } }] }));
    if (rows > 1 && secondPage(query)) for (let at = 1; at < rows; at++) record.resources.push(edit(record.resources[0], "resource.resource_id", `${charger}:${at}`));
    return reply(answer(field, record));
  });
  page.shell._portalCatalogEndpoint = "/catalog";
  page.shell._admittedPortalCatalog = change(portalAt(admitted), 0);
  await page.shell.refreshSemanticGraph();
  const open = async () => {
    page.nav.children.find((button) => button.textContent === "lens.energy_flow").click();
    for (let turn = 0; page.view.attributes["aria-busy"] === "true"; turn += 1) {
      assert.ok(turn < 1000, "the graph view stays busy");
      await new Promise(setImmediate);
    }
  };
  await open();
  const cards = () => page.view.children[0].children.map((child) => child.innerHTML ?? "").join("");
  return { ...page, reads, cards, portalAt, open };
}

test("a lens view takes the rows and the groups of its own cut when only another asset changed", async () => {
  const gained = await movingPage({ newest: "second", catalogs: ["second"], members: ["second"] });
  assert.equal(gained.notice.textContent, "");
  assert.deepEqual(gained.reads, ["lens newest", "lens second next", "catalog second", "members second"]);
  assert.match(gained.cards(), /Readings<.*Power: 0e0 unit.watt/);
  // The admitted action of the row is listed once, under no group: the catalog does
  // not state that the group without a field is bound.
  assert.doesNotMatch(gained.cards(), /Controls|allocate-first/);
  assert.deepEqual(gained.cards().match(/Action: [^<]+/g), ["Action: allocate-second"]);
  assert.match(gained.view.text, /Action: allocate-second/); assert.doesNotMatch(gained.view.text, /allocate-first/);
  const lost = await movingPage({ newest: "second", catalogs: ["second"], members: ["first"] });
  assert.match(lost.cards(), /Controls<.*Action: allocate-second/);
  assert.doesNotMatch(lost.cards(), /Readings|Power|allocate-first/);
  // An admitted catalog of the cut of the view is read again too, and the view is not.
  const same = await movingPage({ admitted: "second", newest: "second", catalogs: ["second"], members: ["second"] });
  assert.deepEqual(same.reads, ["lens newest", "lens second next", "catalog second", "members second"]);
  assert.match(same.cards(), /Power: 0e0 unit.watt/);
});

// The charger has the page of one driver, and a second charger has the page of
// another driver. hosted gives the drivers whose page the host holds at a read.
const twoPages = (hosted) => (portal, read) => {
  const [, twin] = portal.resources, other = "fixture.other";
  twin.contribution_driver_id = other;
  for (const rows of [portal.contributions, portal.descriptors]) rows.push({ ...structuredClone(rows[0]), driver_id: other });
  portal.actions.push({ ...structuredClone(portal.actions[0]), id: "release", resource_id: twin.resource_id, contribution_driver_id: other });
  const held = (row) => hosted(read).includes(row.contribution_driver_id ?? row.driver_id);
  for (const rows of ["contributions", "descriptors", "resources", "actions"]) portal[rows] = portal[rows].filter(held);
  return portal;
};

test("a lens view opened again drops a page that was withdrawn at the same cut and keeps the live one", async () => {
  const hosted = [["fixture.driver", "fixture.other"], ["fixture.driver", "fixture.other"], ["fixture.other"], []];
  const page = await movingPage({ newest: "first", catalogs: ["first", "first", "first"], members: [], rows: 2, change: twoPages((read) => hosted[read]) });
  const first = new RegExp(`— ${charger}<.*Action: allocate-first`), live = new RegExp(`fixture.other/portal.fixture@1.0.0 — ${charger}:1<.*Action: release`);
  assert.match(page.cards(), first); assert.match(page.cards(), live);
  assert.match(page.view.text, /Action: allocate-first.*Action: release/);

  await page.open();
  assert.equal(page.notice.textContent, "");
  assert.doesNotMatch(page.cards(), /fixture.driver|allocate-first/);
  assert.match(page.cards(), live);
  assert.doesNotMatch(page.view.text, /allocate-first/); assert.match(page.view.text, /Action: release/);
  // The resource itself stays in the graph.
  assert.match(page.view.text, new RegExp(`Resource tree ${station} ${charger} `));
  const reads = ["lens newest", "lens first next", "catalog first", "members first"];
  assert.deepEqual(page.reads, [...reads, ...reads]);

  // The last page is withdrawn too. A catalog without rows names no cut.
  await page.open();
  assert.equal(page.notice.textContent, "");
  assert.equal(page.cards(), "<li>No admitted semantic contributions.</li>");
  assert.doesNotMatch(page.view.text, /Action:/);
});

test("a lens view opened again shows no contribution if the catalog of the same cut cannot be read", async () => {
  const page = await movingPage({ newest: "first", catalogs: ["first", null, null, null], members: ["first"] });
  assert.match(page.cards(), /Power: 0e0 unit.watt/); assert.match(page.view.text, /Action: allocate-first/);
  page.reads.length = 0;
  await page.open();
  assert.deepEqual(page.reads, ["lens newest", "lens first next", "catalog null", "catalog null", "catalog null"]);
  assert.match(page.notice.textContent, /Contributions are not shown/);
  assert.match(page.view.text, new RegExp(`Capability tree ${charger} evse.capability.read.evse`));
  assert.doesNotMatch(page.view.text, /Action:/);
  assert.equal(page.cards(), "");
});

test("a lens view that is replaced during the catalog read of the same cut reads no other catalog", async () => {
  const { context } = graphHarness("../../static/assets/app.js", { fetch: async (_url, { signal }) => {
    catalogReads += 1;
    controller.abort();
    assert.equal(signal.aborted, true);
    throw new Error("aborted");
  } });
  let catalogReads = 0;
  const controller = new AbortController(), admitted = servedContribution();
  const read = context.readLensContributions(async () => ({ cut: { cut_id: digest("cut") } }), admitted, "/catalog", controller.signal);
  await assert.rejects(read, /aborted/);
  assert.equal(catalogReads, 1);
});

test("a lens view reads every page of the lens at the cut of a catalog that moved on", async () => {
  const page = await movingPage({ newest: "second", catalogs: ["third"], members: ["third"], retained: ["second", "third"] });
  assert.equal(page.notice.textContent, "");
  assert.deepEqual(page.reads, ["lens newest", "lens second next", "catalog third", "lens third", "lens third next", "members third"]);
  assert.match(page.cards(), /Power: 0e0 unit.watt/);
  assert.match(page.view.text, /Action: allocate-third/);
});

test("a lens view without a catalog of its cut shows the graph and no contribution", async () => {
  // The first read is refused, and the host has dropped the cuts of the other two.
  const page = await movingPage({ newest: "second", catalogs: [null, "third", "fourth"], members: ["first", "second"] });
  assert.deepEqual(page.reads, ["lens newest", "lens second next", "catalog null", "catalog third", "lens gone", "catalog fourth", "lens gone"]);
  assert.match(page.notice.textContent, /Contributions are not shown/);
  assert.match(page.view.text, new RegExp(`Capability tree ${charger} evse.capability.read.evse`));
  assert.doesNotMatch(page.view.text, /Action:/);
  assert.equal(page.cards(), "");
});

test("the parts of a lens view stay on the cut of the view when another catalog is admitted", async () => {
  const page = await movingPage({ newest: "second", catalogs: ["second"], members: ["first"], rows: 17 });
  const [range, cards, , next] = page.view.children[0].children.slice(-4);
  assert.equal(range.textContent, "Contributions 1-16 of 17.");
  const reads = page.reads.length, last = `${charger}:16`;
  page.shell._admittedPortalCatalog = page.portalAt("first");
  next.click();
  assert.equal(range.textContent, "Contributions 17-17 of 17.");
  assert.match(cards.innerHTML, new RegExp(`— ${last}<`));
  assert.doesNotMatch(cards.innerHTML, /Readings|Power/);
  assert.equal(page.reads.length, reads);
});

test("a lens view shows no row and no action of another cut", () => {
  const { context, node } = graphHarness("../src/app.js", { TextEncoder });
  const portal = actionContribution(), [row] = portal.resources;
  const result = (cut_id) => ({ lens: "lens.energy_flow", cut: { cut_id, members: [{ asset_id: row.source.asset_id, snapshot_id: row.source.snapshot_id }] }, relations: [], services: [], capabilities: [], facts: [],
    resources: [{ asset_id: row.source.asset_id, depth: 0, resource: { resource_id: charger } }] });
  const render = (cut) => {
    const out = node();
    context.renderPortalGraphView(out, servedCatalog(), result(cut), "lens", "lens.energy_flow", portal, () => {});
    return out.text + out.children[0].children.at(-1).innerHTML;
  };
  assert.match(render(digest("cut")), new RegExp(`Action: allocate[\\s\\S]*— ${charger}`));
  assert.doesNotMatch(render(digest("other")), new RegExp(`Action: allocate|— ${charger}`));
});

test("served page navigates the canonical records of the gateway across pages of one cut", async () => {
  const page = await openPage(gateway);
  assert.equal(page.notice.textContent, "");
  assert.deepEqual(page.nav.children.map((button) => button.textContent), ["Installation tree", "lens.energy_flow", "lens.electrical", "lens.equipment_composition", "physical", "energy", "hydraulic", "control", "diagnostic", "provenance"]);
  const pinned = `cut_id:"${digest("cut")}",page_token:"pt1.second"`;
  const relationText = `${station} → ${charger} — evse.relation.asset_evse (current)`;

  // A lens without a declared depth reads to the traversal bound.
  for (const [lens, depth] of [["lens.energy_flow", 16], ["lens.electrical", 32]]) {
    page.queries.length = 0;
    await page.open(lens);
    const request = `query PortalGraph { semantic_lens(lens:"${lens}",entry:{kind:"lens_roots",lens:"${lens}"},direction:"both",depth:${depth},page_size:4096`;
    assert.deepEqual(page.queries, [`${request}) }`, `${request},${pinned}) }`]);
    assert.equal(page.notice.textContent, "");
    assert.equal(page.view.text, `${lens} Partial — available resources and relations are shown. Resource tree ${station} ${charger} Capability tree ${charger} evse.capability.read.evse Relations ${relationText}`);
  }

  page.queries.length = 0;
  await page.open(charger, page.view);
  const request = `query PortalGraph { semantic_traversal(planes:["physical","energy","hydraulic","control","diagnostic","provenance"],entry:{kind:"resource",resource:"${charger}"},direction:"both",depth:32,page_size:4096`;
  assert.deepEqual(page.queries, [`${request}) }`, `${request},${pinned}) }`]);
  assert.equal(page.view.text, `${charger} Partial — available resources and relations are shown. ${charger} ${station} physical ${relationText} energy ${relationText}`);

  await page.open("Installation tree");
  assert.match(page.view.text, new RegExp(`^Installation tree Partial.* ${station} ${charger} Relations `));
  await page.open("energy");
  assert.match(page.queries.at(-1), /planes:\["energy"\],entry:\{kind:"sites"\},direction:"outgoing"/);
  assert.match(page.view.text, new RegExp(`^energy Partial.* ${station} ${charger} Relations `));
});

test("served page reads the graph records that the gateway vectors pin", async () => {
  const data = new URL("../../../mcp/testdata/", import.meta.url);
  const vectors = JSON.parse(readFileSync(new URL("semantic_graph_vectors.json", data), "utf8"));
  const records = new Map(vectors.reads.map((read) => [read.graphql_field, read.data ?? JSON.parse(readFileSync(new URL(read.data_file, data), "utf8"))]));
  const page = await openPage((field) => reply(answer(field, field === "semantic_element_catalog" ? { ...servedCatalog(), digest: "$catalog" } : records.get(field))));
  await page.open("lens.equipment_composition");
  assert.equal(page.notice.textContent, "");
  assert.match(page.view.text, /^lens.equipment_composition Partial.* Resource tree resource:equipment:a resource:equipment:b /);
  const traversal = records.get("semantic_traversal");
  const view = await page.context.readPortalGraph("/graphql", "semantic_traversal", { entry: traversal.entry });
  assert.equal(JSON.stringify(view), JSON.stringify(traversal));
  records.set("semantic_traversal", { ...traversal, cut_id: 1 });
  await assert.rejects(page.context.readPortalGraph("/graphql", "semantic_traversal", { entry: traversal.entry }), /invalid graph page/);
});

const edit = (source, path, value, ...rest) => {
  const record = structuredClone(source);
  const keys = path.split("."), last = keys.pop();
  const parent = keys.reduce((node, key) => node[key], record);
  if (value === undefined) delete parent[last]; else parent[last] = value;
  return rest.length ? edit(record, ...rest) : record;
};

// Each row pairs a member with the value that replaces it; undefined removes it.
const catalogEdits = [["digest"], ["planes"], ["lenses"], ["entries"], ["planes.0.ID"], ["lenses.0.ID"], ["lenses.0.MaxDepth"], ["lenses.0.MaxDepth", -1], ["lenses.0.MaxDepth", 33], ["lenses.0.MaxDepth", "16"],
  // A lens has declared planes, and names either no relation or catalog relations in its planes.
  ...[undefined, null, "energy", [], [1], ["undeclared"], ["energy", "undeclared"]].map((planes) => ["lenses.0.Planes", planes]),
  ...[undefined, 1, [], [1], [{}], [servedCatalog().entries[1].Ref], [servedCatalog().entries[2].Ref], [edit(servedCatalog().entries[0].Ref, "version", "2.0.0")], [servedCatalog().entries[0].Ref, servedCatalog().entries[1].Ref]]
    .map((relations) => ["lenses.1.Relations", relations]),
  ["entries.0.ElementKind"], ["entries.0.Ref"], ["entries.0.Ref.id"], ["entries.0.Ref.version"], ["entries.0.Ref.owner"], ["entries.0.Ref.owner.kind"], ["entries.0.Ref.owner.kind", "other"],
  ["entries.0.Ref.owner.pack"], ["entries.0.Ref.owner.pack.id"], ["entries.0.Ref.owner.pack.version"], ["entries.1.Ref.owner.contract"], ["entries.0.Planes"], ["entries.0.Planes", [1]],
  ["entries.0.Planes", ["undeclared"]], ["entries.0.Planes", ["physical", "undeclared"]],
  // The closed members of an entry agree with its planes, attributes and owner.
  ...["relatoin", "Relation", "fact", null].map((kind) => ["entries.0.ElementKind", kind]), ["entries.2.ElementKind", "relation"], ["entries.2.ElementKind", "presentatoin"], ["entries.2.Disposition", "other"], ["entries.0.Relation", null],
  ...["other", "unsupported", null, undefined].map((disposition) => ["entries.0.Disposition", disposition]), ["entries.2.Disposition", "member"], ["entries.0.Planes", null], ["entries.0.Planes", []],
  ["planes.5.ID", "provenence", "entries.1.Planes", ["provenence"]],
  // SemReg gives all six planes and at least one relation in them.
  ["planes", [], "lenses", [], "entries", []], ["planes", [], "lenses", [], "entries", [servedCatalog().entries[2]]], ["entries", [], "lenses.1.Relations", null], ["entries", [servedCatalog().entries[2]], "lenses.1.Relations", null],
  ...[2, 3, 4].map((at) => ["planes", servedCatalog().planes.filter((_, index) => index !== at)]), ["planes", [...servedCatalog().planes, servedCatalog().planes[2]]],
  ["entries.0.Ref.owner.contract", "helianthus.semantic.kernel/v1"], ["entries.1.Ref.owner.contract", "helianthus.semantic.kernel/v2"], ["entries.0.Ref.id", "native.relation"],
  ["entries.0.Ref.owner", { kind: "native", repository: "fixture" }],
  // A plane, a lens and an entry each have one definition, whatever else a copy says.
  ["entries.0.Planes", ["physical", "physical"]], ["planes.1.ID", "physical", "entries.0.Planes", ["physical"]], ["lenses.1.ID", "lens.energy_flow"],
  ...[[], ["Planes", ["energy"]], ["Planes", ["energy"], "Ref.owner.pack.note", "copy"], ["ElementKind", "fact", "Relation", null, "Fact", servedCatalog().entries[3].Fact]]
    .map((row) => ["entries", [...servedCatalog().entries, row.length ? edit(servedCatalog().entries[0], ...row) : servedCatalog().entries[0]]]),
  // A member fact names the dimension of its subject, and a member service the kind or classes of its resource.
  ...["Fact", "Fact.Subject", "Fact.Subject.Status", "Fact.Subject.Dimension", "Fact.Subject.Dimension.id"].flatMap((member) => [undefined, null, 1].map((value) => [`entries.3.${member}`, value])),
  ["entries.3.Fact.ValueKind"], ["entries.3.Fact.ValueKind", "invented"],
  ["entries.7.Capability.Service"], ["entries.7.Capability.Service", null],
  ["entries.3.Fact.Subject.Status", "unresolved"], ["entries.4.Service", null], ...[undefined, null, "", 1].map((kind) => ["entries.4.Service.SubjectKind", kind]), ...[null, [], [1]].map((classes) => ["entries.6.Service.SubjectClasses", classes])];
const cutEdits = (at) => [["cut_id"], ["completeness"], ["completeness", "whole"], ["members"], ["members.0.asset_id"], ["members.0.snapshot_id"],
  ["not_included", null], ["not_included.0.asset_id"], ["not_included.0.reason"], ["not_included.0.reason", "source_unavailible"], ["excluded", [1]]].map(([path, value]) => [at + path, value]);
const pageEdits = [["catalog"], ["catalog", digest("other catalog")], ["entry"], ["entry.kind", "other"], ["entry_status", 1], ["entry_status", "no_site"], ["entry_status", "no_lens_root"], ["next_page", 1], ["resources"], ["resources.0.asset_id"], ["resources.0.asset_id", "asset:outside"], ["resources.0.depth"], ["resources.0.depth", -1],
  ["relations", null], ["relations.0.asset_id"], ["relations.0.definition"], ["relations.0.definition.id"], ["relations.0.definition.version"], ["relations.0.definition.owner"], ["relations.0.definition.owner.kind"],
  ["relations.0.definition.owner.pack"], ["relations.0.definition.owner.pack.id"], ["relations.0.definition.owner.pack.version"], ["relations.0.definition.owner", { kind: "core" }], ["relations.0.from"], ["relations.0.to"], ["relations.0.state"], ["relations.0.coherence"],
  ...["current", "other", 1].flatMap((value) => [["relations.0.state", value], ["relations.0.coherence", value]]), ["relations.0.state", "rejected", "relations.0.coherence", "current"]];
// A lens gives its omissions only as rows of cut.not_included, and never an excluded list.
const omission = { asset_id: "asset:omitted", reason: "source_unavailable" };
const omissionEdits = [...["omitted", "", null, {}, [], [1], [omission]].map((value) => ["not_included", value]), ["excluded", "omitted"], ["excluded", ["asset:instance:one"]],
  ["cut.excluded", []], ["cut.not_included", "omitted"], ["cut.not_included", [1]]];
const lensEdits = [["cut"], ...cutEdits("cut."), ...omissionEdits, ...pageEdits, ["entry.lens", "lens.electrical"], ["lens"], ["lens", "lens.electrical"], ["resources.0.resource"], ["resources.0.resource.resource_id"],
  ["relations.0.in_plane"], ["relations.0.in_plane", false], ["relations.0.state", "candidate"], ["relations.0.coherence", "stale"], ["facts", null]];
const factEdits = [["subject"], ["subject", 1], ["key"], ["key.pack_id"], ["key.pack_version"], ["key.fact_id"], ["key.dimensions"], ["candidates"], ["candidates.0", 1], ["conflicts"],
  ...["candidate_id", "revision", "key", "key.pack_id", "key.pack_version", "key.fact_id", "key.dimensions", "key.dimensions.0.id", "key.dimensions.0.value", "key.dimensions.0.value.text", "quality", "quality.assertion", "quality.qualification", "quality.promotion", "quality.validity", "quality.availability",
    "binding_id", "source_epoch_id", "driver_generation", "value", "value.kind", "value.quantity", "value.quantity.number", "value.quantity.number.coefficient", "value.quantity.number.exponent10", "value.quantity.unit", "origin", "origin.kind", "times", "evidence"].map((member) => [`candidates.0.${member}`])]
  .concat([["candidates.0.value", null], ["candidates.0.value.quantity", null], ["candidates.0.value.quantity.number.coefficient", 0], ["candidates.0.value.quantity.number.coefficient", "1.5"],
    ["candidates.0.value.quantity.number.exponent10", "0"], ["candidates.0.value.quantity.unit", 1], ["candidates.0.quality.assertion", "other"],
    ...[{ kind: "other", other: 1 }, { kind: "boolean", boolean: "true" }, { kind: "text", text: 1 }, { kind: "symbol", symbol: { token: "a", known: true } }, { kind: "symbol", symbol: { namespace: "a", known: true } },
      { kind: "symbol", symbol: { namespace: "a", token: "a" } }, { kind: "symbols", symbols: {} }, { kind: "symbols", symbols: [{ namespace: "a", token: "a" }] },
      { kind: "time", time: { clock_id: "clock.utc", uncertainty_ns: "0" } }, { kind: "time", time: { unix_nanoseconds: "1", uncertainty_ns: "0" } },
      { kind: "time", time: { unix_nanoseconds: "1", clock_id: "clock.utc" } }, { kind: "records", records: {} },
      // A native symbol is never known, any other always is, and a value has one payload.
      ...[["native.fixture", true], ["evse.mode", false]].flatMap(([namespace, known]) => [{ kind: "symbol", symbol: { namespace, token: "a", known } },
        { kind: "symbols", symbols: [{ namespace: "evse.mode", token: "a", known: true }, { namespace, token: "b", known }] }]),
      { kind: "text", text: "a", boolean: true }].map((value) => ["candidates.0.value", value])])
  .map(([path, value]) => [`facts.0.${path}`, value]);
// The source path is whole for a native or observed candidate and absent for an inferred or declared one.
const candidateAt = "facts.0.candidates.0.";
const withoutPath = ["binding_id", "source_epoch_id", "driver_generation"].flatMap((member) => [candidateAt + member, undefined]);
// Only a native origin names a source path.
const originKind = (kind) => [`${candidateAt}origin.kind`, kind, ...["binding_id", "source_epoch_id", "source_id"].flatMap((member) => [`${candidateAt}origin.${member}`, undefined]),
  ...(kind === "declared" ? [`${candidateAt}origin.evidence.0.kind`, "certification"] : [])];
const inferred = [`${candidateAt}quality.assertion`, "inferred"];
// A driver generation and a candidate revision are positive 64-bit integers in canonical decimal form.
const notPositive = ["invalid", "0", "-1", "01", "18446744073709551616", 1];
const derivation = () => ({ algorithm: "fixture.sum", version: "1.0.0", evidence: [], inputs: [{ candidate_id: "candidate:input", candidate_revision: "1",
  source_paths: [{ binding_id: "binding:fixture", source_id: "source:fixture", source_epoch_id: "incarnation.fixture.1", driver_generation: "1" }] }] });
const derived = [...withoutPath, ...originKind("derived"), ...inferred, `${candidateAt}derivation`];
// An inferred candidate carries a whole derivation; an observed or declared one carries none.
const derivationEdits = [[`${candidateAt}derivation`, 17], [`${candidateAt}derivation`, derivation()], [...withoutPath, ...originKind("declared"), `${candidateAt}derivation`, derivation()],
  [...derived, undefined], [...derived, 17], [...derived, null], [...derived, edit(derivation(), "inputs", [])], [...derived, edit(derivation(), "inputs.0.source_paths", [])],
  ...["algorithm", "version", "evidence", "inputs", "inputs.0.candidate_id", "inputs.0.candidate_revision", "inputs.0.source_paths",
    ...["binding_id", "source_id", "source_epoch_id", "driver_generation"].map((member) => `inputs.0.source_paths.0.${member}`)].map((member) => [...derived, edit(derivation(), member, undefined)]),
  ...["inputs.0.candidate_revision", "inputs.0.source_paths.0.driver_generation"].flatMap((member) => notPositive.map((value) => [...derived, edit(derivation(), member, value)]))];
// A value is forbidden for these qualities.
const valueEdits = [["availability", "withdrawn"], ["qualification", "unsupported"], ["qualification", "rejected"]].map(([axis, value]) => [`${candidateAt}quality.${axis}`, value]);
// The rows of a page belong to its own resources, and its cut has the snapshots of the first page.
const placeEdits = [["services.0.resource", station], ["facts.0.subject", station]];
const snapshotEdits = (at) => [[`${at}members.0.snapshot_id`, digest("other snapshot")], [`${at}members.0.asset_id`, "asset:other"], [`${at}members`, []], [`${at}excluded`, ["asset:excluded"]]];
const pathEdits = [withoutPath, [...withoutPath, ...inferred], [...withoutPath, ...originKind("operator")], [...withoutPath, ...originKind("operator"), `${candidateAt}quality.assertion`, "other"], originKind("other"), originKind("declared"), [...originKind("derived"), ...inferred, `${candidateAt}derivation`, derivation()]];
// The other members that the page decides on or prints: a closed set for each
// quality axis, the four required times, whole evidence, origin, causal context
// and conflicts, and at least one candidate, each with the key of its fact.
const evidenceMembers = ["owner", "kind", "digest", "contract", "access", "redaction"];
const causal = () => ({ origin: servedLens()[1].facts[0].candidates[0].origin, correlation_id: "correlation:fixture", hop_count: 1, max_hops: 2,
  first_seen_at: { clock_id: "clock.utc", uncertainty_ns: "0", unix_nanoseconds: "1000" }, expires_at: { clock_id: "clock.utc", uncertainty_ns: "0", unix_nanoseconds: "2000" }, path: ["target:fixture"] });
const conflict = () => ({ conflict_id: digest("conflict"), kind: "value", state: "open", candidates: ["candidate:a", "candidate:power"], evidence: servedLens()[1].facts[0].candidates[0].evidence });
// Candidates and a conflict as returned on a lens page.
const rival = (...row) => edit(servedLens()[1].facts[0].candidates[0], "candidate_id", "candidate:a", "binding_id", "binding:other@fixture", "origin.binding_id", "binding:other@fixture",
  "value.quantity.number.coefficient", "5", ...row);
const conflicting = (conflicts = [conflict()], other = rival()) => ["facts.0.candidates", [other, servedLens()[1].facts[0].candidates[0]], "facts.0.conflicts", conflicts];
const conflictEdits = [["facts.0.conflicts", [conflict()]], conflicting([conflict(), conflict()]), conflicting([1]),
  ...Object.keys(conflict()).map((member) => conflicting([edit(conflict(), member, undefined)])),
  ...[["state", "resolved"], ["state", "Open"], ["state", null], ["kind", "unit"], ["conflict_id", ""], ["candidates", "candidate:power"],
    ["candidates", ["candidate:power"]], ["candidates", ["candidate:a", "candidate:a"]], ["candidates", ["candidate:b", "candidate:power"]],
    ["candidates", [1, "candidate:power"]], ["evidence", []]].map((row) => conflicting([edit(conflict(), ...row)]))];
// Within a fact each candidate has its own identifier, and each capability has its own instance.
const twice = (...row) => ["facts.0.candidates", [servedLens()[1].facts[0].candidates[0], edit(servedLens()[1].facts[0].candidates[0], "revision", "1", ...row)]];
const [capability] = servedLens()[1].capabilities;
const identityEdits = [twice(), twice("revision", "2"), twice("binding_id", "binding:other@fixture", "origin.binding_id", "binding:other@fixture"),
  ...[undefined, null, "", 1].flatMap((instance) => [["capabilities.0.instance_id", instance], ["capabilities", [capability, edit(capability, "instance_id", instance)]]]),
  ["capabilities", [capability, capability]]];
// A fact key may have other dimensions beside the one that names its subject.
const qualified = (...values) => ["facts.0.key.dimensions", `${candidateAt}key.dimensions`]
  .flatMap((path) => [path, [...servedLens()[1].facts[0].key.dimensions, ...values.map((value) => ({ id: "evse.dimension.measurement_type", value }))]]);
// The same symbol rule holds for a dimension, which has no time, set or record value.
const dimensionEdits = [{ kind: "symbol", symbol: { namespace: "native.fixture", token: "a", known: true } }, { kind: "symbol", symbol: { namespace: "evse.mode", token: "a", known: false } },
  { kind: "time", time: { clock_id: "clock.utc", uncertainty_ns: "0", unix_nanoseconds: "1000" } }, { kind: "symbols", symbols: [] }, { kind: "records", records: [] }]
  .map((value) => qualified(value));
const dimensionValues = [{ kind: "symbol", symbol: { namespace: "native.fixture", token: "a", known: false } }, { kind: "symbol", symbol: { namespace: "evse.mode", token: "a", known: true } }, { kind: "boolean", boolean: false },
  { kind: "quantity", quantity: { number: { coefficient: "1", exponent10: 0 }, unit: "unit.watt" } }];
const certification = [`${candidateAt}origin.evidence.0.kind`, `${candidateAt}evidence.0.kind`].map((path) => [path, "certification"])
  .concat([[...withoutPath, ...originKind("declared"), `${candidateAt}origin.evidence.0.kind`, "evidence.synthetic"]]);
const shownEdits = [
  ...["assertion", "qualification", "promotion", "validity", "availability", "freshness"].flatMap((axis) => [undefined, "other", 1].map((value) => [`quality.${axis}`, value])),
  ["quality.reasons"], ["quality.reasons", [1]],
  ...["driver_generation", "revision"].flatMap((member) => notPositive.map((value) => [member, value])),
  ...["received_at", "evaluated_at"].flatMap((at) => [[`times.${at}`], [`times.${at}`, null], [`times.${at}.clock_id`], [`times.${at}.unix_nanoseconds`], [`times.${at}.unix_nanoseconds`, 1000], [`times.${at}.unix_nanoseconds`, "soon"],
    [`times.${at}.uncertainty_ns`], [`times.${at}.uncertainty_ns`, "-1"]]),
  ...["receipt_monotonic", "evaluate_monotonic"].flatMap((at) => [[`times.${at}`], [`times.${at}.clock_epoch_id`], [`times.${at}.nanoseconds`], [`times.${at}.nanoseconds`, "-1"]]),
  ["times.phenomenon_at", null], ["times.source_at", { clock_id: "clock.utc" }],
  ...["evidence", "origin.evidence"].flatMap((at) => [[at], [at, []], ...evidenceMembers.map((member) => [`${at}.0.${member}`])]),
  ["origin.origin_id"], ["origin.kind", "other"], ["origin.source_id"], ["origin.source_epoch_id"], ["origin.binding_id"],
  ...["evidence", "origin.evidence"].flatMap((at) => [[`${at}.0.access`, "secret"], [`${at}.0.redaction`, "partial"], [`${at}.0.access`, "restricted"]]),
  inferred.map((value) => value.replace(candidateAt, "")), ["origin.kind", "derived"], ["origin.kind", "projection"],
  ...Object.keys(causal()).map((member) => ["causal", edit(causal(), member, undefined)]), ["causal", null],
  ...[17, null, ""].map((value) => ["causal", edit(causal(), "parent_correlation_id", value)]),
  ["key.fact_id", "evse.other"],
  ["origin.binding_id", "binding:other@fixture"], ["origin.source_epoch_id", "incarnation.fixture.2"], ["origin.kind", "operator"],
  ...["binding_id", "source_epoch_id", "source_id"].map((member) => ["origin", edit(servedLens()[1].facts[0].candidates[0].origin, "kind", "operator",
    ...["binding_id", "source_epoch_id", "source_id"].filter((other) => other !== member).flatMap((other) => [other, undefined]))]),
  ...[["0", 1], ["1", 19], ["1", -19], ["1", 0.5], ["10", 0], ["-150", 1], ["-0", 0]].map(([coefficient, exponent10]) => ["value.quantity.number", { coefficient, exponent10 }]),
].map(([path, value]) => [candidateAt + path, value]).concat([["facts.0.candidates", []], ...conflictEdits, ...dimensionEdits, ...certification]);
const lensLastEdits = [...omissionEdits, ["facts.0.asset_id"], ["services.0.asset_id"], ["capabilities.0.asset_id"], ...factEdits, ...pathEdits, ...shownEdits, ...derivationEdits, ...valueEdits, ...identityEdits, ...placeEdits, ...snapshotEdits("cut."), ["services", null], ["services.0.instance_id"], ["services.0.resource"], ["services.0.resource", 1], ["services"], ["capabilities", null], ["capabilities.0.service_instance"], ["capabilities.0.definition"], ["capabilities.0.definition.id"],
  ["cut.cut_id", digest("other cut")]];
const traversalEdits = [...cutEdits(""), ...pageEdits, ["relations.0.in_plane", false], ["relations.0.in_plane", true], ["entry.resource", station], ["resources.0.resource_id"]];
const traversalLastEdits = [...snapshotEdits(""), ["frontier", null], ["frontier.0.resource_id"], ["frontier.0.reason"], ["frontier.0.reason", "depth"], ["frontier.0.not_followed"], ["frontier.0.not_followed", 0], ["cut_id", digest("other cut")],
  ["cut", { cut_id: digest("cut") }], ["cut_id", digest("other cut"), "cut", { cut_id: digest("cut") }]];

const name = ([path, value, ...rest]) => `${path}=${JSON.stringify(value)}${rest.length ? ` ${name(rest)}` : ""}`;
const brokenReplies = (field, record) => [
  ["an object in place of the string", reply({ data: { [field]: record } })],
  ["a list around the string", reply({ data: { [field]: [JSON.stringify(record)] } })],
  ["invalid JSON", reply({ data: { [field]: JSON.stringify(record).slice(0, -1) } })],
  ["a JSON list", reply(answer(field, [record]))],
  ["a JSON null", reply(answer(field, null))],
  ["a null field", reply({ data: { [field]: null } })],
  ["no data", reply({})],
  ["an API error", reply({ data: { [field]: null }, errors: [{ message: "revision conflict", extensions: { code: "revision_conflict" } }] })],
  ["an API error beside a record", reply({ ...answer(field, record), errors: [{ message: "partial" }] })],
  ["an HTTP failure", reply(answer(field, record), false)],
];

test("served page refuses a catalog that is not one complete canonical record and keeps the navigation", async () => {
  let current = reply(answer("semantic_element_catalog", servedCatalog()));
  const page = await openPage(() => current);
  const buttons = page.nav.children;
  const cases = [...brokenReplies("semantic_element_catalog", servedCatalog()),
    ...catalogEdits.map((row) => [name(row), reply(answer("semantic_element_catalog", edit(servedCatalog(), ...row)))])];
  for (const [label, broken] of cases) {
    current = broken;
    await page.shell.refreshSemanticGraph();
    assert.equal(page.notice.textContent, "Semantic graph unavailable. The last valid view is unchanged.", label);
    assert.equal(page.nav.children, buttons, label);
  }
});

test("served page refuses a broken page or a page from another cut and keeps the last valid view", async () => {
  let override;
  const page = await openPage((field, query) => (field !== "semantic_element_catalog" && override?.(field, secondPage(query))) || gateway(field, query));
  await page.open("lens.energy_flow");
  const valid = page.view.children[0];
  const reads = [
    ["semantic_lens", () => servedLens(), [lensEdits, lensLastEdits], () => page.open("lens.energy_flow")],
    ["semantic_traversal", () => servedTraversal({ kind: "resource", resource: charger }), [traversalEdits, traversalLastEdits], () => page.open(charger, page.view)],
  ];
  for (const [field, records, editsByPage, open] of reads) {
    for (const at of [0, 1]) {
      const cases = [...brokenReplies(field, records()[at]), ...editsByPage[at].map((row) => [name(row), reply(answer(field, edit(records()[at], ...row)))])];
      for (const [label, broken] of cases) {
        const message = `${field} page ${at + 1}: ${label}`;
        let used = false;
        override = (read, index) => { if (index !== at) return undefined; used = true; assert.equal(read, field); return broken; };
        await open();
        assert.ok(used, message);
        assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", message);
        assert.equal(page.view.children[0], valid, message);
      }
    }
  }
  override = undefined;
  await page.open(charger, page.view);
  assert.equal(page.notice.textContent, "");
  assert.notEqual(page.view.children[0], valid);
});

test("served page keeps a lens capability and value when a continuation breaks a member they need", async () => {
  // Every page of a lens repeats its omissions, so an admitted cut is on both pages.
  let pages = servedLens(), admitted = false;
  const page = await openPage((field, query) => field === "semantic_lens" ? reply(answer(field, pages[secondPage(query)])) : gateway(field, query));
  page.shell._admittedPortalCatalog = servedContribution();
  const open = async (...row) => {
    const [first, second] = servedLens(), last = row.length ? edit(second, ...row) : second;
    pages = [admitted ? { ...first, cut: last.cut } : first, last];
    await page.open("lens.energy_flow");
    return page.view.children[0].children.at(-1).innerHTML;
  };
  assert.match(await open(), /Power: 0e0 unit.watt/);
  for (const row of [["services.0.resource"], ["services"], ["facts.0.subject"], [`${candidateAt}value.quantity.unit`], [`${candidateAt}value.quantity.number.coefficient`, 0], withoutPath,
    [`${candidateAt}quality.promotion`, "other"], [`${candidateAt}times.received_at`],
    [`${candidateAt}quality.availability`, "withdrawn", `${candidateAt}value.quantity.number.coefficient`, "5"], ["services.0.resource", station], ["facts.0.subject", station],
    ["cut.members.0.snapshot_id", digest("other snapshot")], [`${candidateAt}derivation`, 17],
    [`${candidateAt}origin.binding_id`, "binding:other@fixture"], [`${candidateAt}value.quantity.number.exponent10`, 19],
    ["resources.0.asset_id", "asset:outside"], [`${candidateAt}driver_generation`, "invalid"], [`${candidateAt}revision`, "invalid"],
    [`${candidateAt}value`, { kind: "symbol", symbol: { namespace: "native.fixture", token: "a", known: true } }], conflicting([edit(conflict(), "state", "resolved")]),
    ...identityEdits]) {
    assert.match(await open(...row), /Power: 0e0 unit.watt/, name(row));
    assert.match(page.view.text, new RegExp(`Capability tree ${charger} evse.capability.read.evse`), name(row));
    assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", name(row));
  }

  // Records that SemReg gives without a value, a source path or any fact stay
  // readable, and so do the supported quantity exponents.
  admitted = true;
  for (const [row, text] of [
    [["facts"], /Power: unknown/],
    [["capabilities", [capability, edit(capability, "instance_id", "capability:other@fixture")]], /Power: 0e0 unit.watt/],
    [[`${candidateAt}value`, undefined, `${candidateAt}quality.qualification`, "unsupported"], /Power: withheld/],
    [[`${candidateAt}value`, undefined, `${candidateAt}quality.qualification`, "rejected"], /Power: withheld/],
    [[`${candidateAt}value`, undefined, `${candidateAt}quality.availability`, "withdrawn"], /Power: unknown/],
    [[...derived, derivation()], /Power: withheld/],
    [["cut.completeness", "complete", "cut.not_included", undefined], /Power: 0e0 unit.watt/],
    [[...withoutPath, ...originKind("declared")], /Power: withheld/],
    [originKind("operator"), /Power: 0e0 unit.watt/],
    [[`${candidateAt}quality.promotion`, "unpromoted"], /Power: withheld/],
    [[`${candidateAt}times.source_at`, { clock_id: "clock.utc", uncertainty_ns: "0", unix_nanoseconds: "-1" }], /Power: 0e0 unit.watt.*source_at/],
    [[...originKind("projection"), `${candidateAt}causal`, causal()], /Power: 0e0 unit.watt.*correlation:fixture/],
    [[`${candidateAt}driver_generation`, "18446744073709551615"], /Power: withheld/],
    [[...withoutPath, ...originKind("declared"), `${candidateAt}evidence.0.kind`, "certification"], /Power: withheld/],
    [conflicting([], rival("value.quantity.number.coefficient", "0")), /Power: 0e0 unit.watt.*Conflicts: \[\]/],
    [conflicting([], rival("quality.promotion", "unpromoted")), /Power: 0e0 unit.watt.*Conflicts: \[\]/],
    ...[["quality.qualification", "candidate"], ["quality.qualification", "rejected", "value", undefined], ["quality.availability", "withdrawn", "value", undefined]]
      .map((row) => [conflicting([], rival(...row)), /Power: 0e0 unit.watt.*Conflicts: \[\]/]),
    // Every other value of a closed set is admitted where no rule ties it to another member.
    ...Object.entries({ qualification: ["candidate", "unknown"], promotion: ["unpromoted"], validity: ["suspect", "bad", "unknown"], availability: ["degraded", "unavailable"], freshness: ["stale", "expired", "unknown"] })
      .flatMap(([axis, values]) => values.map((value) => [[`${candidateAt}quality.${axis}`, value], new RegExp(`Quality: .*${axis}&quot;:&quot;${value}`)])),
    ...[["public", "redacted"], ["authorized", "none"], ["restricted", "metadata_only"]].map(([access, redaction]) => [[`${candidateAt}evidence.0.access`, access, `${candidateAt}evidence.0.redaction`, redaction], new RegExp(`Evidence: .*${access}.*${redaction}`)]),
    ...["publication_withheld", "excluded", "ungraphed"].map((reason) => [["cut.not_included.0.reason", reason], /Power: 0e0 unit.watt/]),
    ...dimensionValues.map((value) => [qualified(value), /key=.*measurement_type/]),
    // The overview withholds an open conflict too.
    [conflicting(), /Power: withheld.*Conflicts: \[\{.*candidate:a/],
    ...[[{ kind: "quantity", quantity: { number: { coefficient: "-15", exponent10: 2 }, unit: "unit.watt" } }, /Power: -15e2 unit.watt/],
      ...[18, -18].map((exponent10) => [{ kind: "quantity", quantity: { number: { coefficient: "1", exponent10 }, unit: "unit.watt" } }, new RegExp(`Power: 1e${exponent10} unit.watt`)]),
    ].map(([value, text]) => [[`${candidateAt}value`, value], text]),
  ]) {
    assert.match(await open(...row), text, name(row));
    assert.equal(page.notice.textContent, "", name(row));
  }
});

const refusedView = "Semantic graph view unavailable. The last valid view is unchanged.";

test("served page displays SemReg conflicts and rejects a dangling candidate reference", async () => {
  const [first, second] = servedLens();
  let last = second;
  const page = await openPage((field, query) => field === "semantic_lens" ? reply(answer(field, secondPage(query) ? last : first)) : gateway(field, query));
  page.shell._admittedPortalCatalog = servedContribution();
  const subset = edit(conflict(), "candidates", ["candidate:power", "candidate:a"]);
  const otherConflict = edit(conflict(), "conflict_id", digest("other conflict"), "candidates", ["candidate:a", "candidate:third"]);
  const candidates = [rival(), second.facts[0].candidates[0], rival("candidate_id", "candidate:third", "value.quantity.number.coefficient", "7")];
  for (const [label, row, conflicts] of [
    ["no returned conflict", conflicting([]), /Conflicts: \[\]/],
    ["equivalent values", conflicting([conflict()], rival("value.quantity.number.coefficient", "0")), /Conflicts:.*candidate:a.*candidate:power/],
    ["unpromoted candidate", conflicting([conflict()], rival("quality.promotion", "unpromoted")), /Conflicts:.*candidate:a.*candidate:power/],
    ["returned subset and order", ["facts.0.candidates", candidates, "facts.0.conflicts", [subset]], /Conflicts:.*candidate:power.*candidate:a/],
    ["two returned conflicts", ["facts.0.candidates", candidates, "facts.0.conflicts", [subset, otherConflict]],
      new RegExp(`Conflicts:.*${subset.conflict_id}.*${otherConflict.conflict_id}`)],
  ]) {
    last = edit(second, ...row);
    await page.open("lens.energy_flow");
    assert.equal(page.notice.textContent, "", label);
    assert.match(page.view.children[0].children.at(-1).innerHTML, conflicts, label);
  }

  const valid = page.view.children[0];
  last = edit(last, "facts.0.conflicts.1.candidates.1", "candidate:missing");
  await page.open("lens.energy_flow");
  assert.equal(page.notice.textContent, refusedView);
  assert.equal(page.view.children[0], valid);
  await page.open(charger, page.view);
  assert.equal(page.notice.textContent, "");
  assert.match(page.view.text, new RegExp(`^${charger} Partial`));
});

test("served page renders each non-quantity value under its declared fact definition", async () => {
  const [first, second] = servedLens();
  let last = second;
  const page = await openPage((field, query) => field === "semantic_lens" ? reply(answer(field, secondPage(query) ? last : first)) : gateway(field, query));
  const native = { namespace: "native.fixture", token: "a", known: false };
  const known = { namespace: "evse.mode", token: "a", known: true };
  for (const [id, value, text] of [
    ["evse.accuracy.measured", { kind: "boolean", boolean: false }, /Reading: false/],
    ["evse.mode_supported", { kind: "text", text: "" }, /Reading: &lt;empty&gt;/],
    ["evse.status.fault", { kind: "symbol", symbol: native }, /Reading: native.fixture:a \(known=false\)/],
    ["evse.status.fault", { kind: "symbol", symbol: known }, /Reading: evse.mode:a \(known=true\)/],
    ["evse.target.days", { kind: "symbols", symbols: [known, { ...native, token: "b" }] }, /Reading: evse.mode:a \(known=true\), native.fixture:b \(known=false\)/],
    ["evse.target.days", { kind: "symbols", symbols: [] }, /Reading: ;/],
    ["evse.limit.charging_enabled_until", { kind: "time", time: { clock_id: "clock.utc", uncertainty_ns: "0", unix_nanoseconds: "1000" } }, /Reading: 1000 \(clock.utc\)/],
    ["evse.coordination.curve.records", { kind: "records", records: [] }, /Reading: unknown/],
  ]) {
    const { Ref, Fact } = servedCatalog().entries.find((entry) => entry.Ref.id === id);
    const key = { ...second.facts[0].key, fact_id: id, dimensions: [
      { id: Fact.Subject.Dimension.id, value: { kind: "text", text: charger } },
      ...(Fact.Qualifiers ?? []).map((ref) => ({ id: ref.id, value: { kind: "text", text: "fixture" } })),
    ] };
    const fact = edit(second.facts[0], "definition", { id, pack: Ref.owner.pack, version: Ref.version }, "key", key, "candidates.0.key", key, "candidates.0.value", value);
    last = { ...second, facts: [fact] };
    page.shell._admittedPortalCatalog = servedContribution(fact);
    await page.open("lens.energy_flow");
    assert.equal(page.notice.textContent, "", id);
    assert.match(page.view.children[0].children.at(-1).innerHTML, text, id);
  }
});

for (const [label, row] of [
  ["a boolean value for a quantity fact", [`${candidateAt}value`, { kind: "boolean", boolean: false }]],
  ["a fact definition with another version", ["facts.0.definition.version", "2.0.0"]],
  ["an invented capability definition", ["capabilities.0.definition.id", "evse.capability.invented"]],
  ["a capability definition with another version", ["capabilities.0.definition.version", "2.0.0"]],
  ["a capability definition from another pack version", ["capabilities.0.definition.pack", { ...capability.definition.pack, version: "2.0.0" }]],
  ["a declared capability of another service", ["capabilities.0.definition.id", "evse.capability.read.connector"]],
  ["missing bindings on both the service and capability", ["services.0.binding_id", undefined, "capabilities.0.binding_id", undefined]],
  ["empty bindings on both the service and capability", ["services.0.binding_id", "", "capabilities.0.binding_id", ""]],
  ["numeric bindings on both the service and capability", ["services.0.binding_id", 1, "capabilities.0.binding_id", 1]],
]) {
  test(`served page keeps the last valid lens after ${label}`, async () => {
    let pages = servedLens();
    const page = await openPage((field, query) => field === "semantic_lens" ? reply(answer(field, pages[secondPage(query)])) : gateway(field, query));
    page.shell._admittedPortalCatalog = servedContribution();
    await page.open("lens.energy_flow");
    const valid = page.view.children[0];
    const cards = valid.children.at(-1).innerHTML;
    assert.equal(page.notice.textContent, "");
    assert.match(cards, /Power: 0e0 unit.watt/);
    pages = [pages[0], edit(servedLens()[1], ...row)];
    await page.open("lens.energy_flow");
    assert.equal(page.notice.textContent, refusedView, page.view.text);
    assert.equal(page.view.children[0], valid);
    assert.equal(page.view.children[0].children.at(-1).innerHTML, cards);
  });
}

const states = ["candidate", "qualified", "rejected", "conflict"], coherences = ["coherent", "stale", "dangling", "outside_cut", "excluded", "conflict"];
const nonCurrent = states.flatMap((state) => coherences.map((coherence) => [state, coherence])).filter(([state, coherence]) => state !== "qualified" || coherence !== "coherent");

test("served page nests a resource only under a followed relation and refuses a traversal relation that is not current", async () => {
  let row, depth;
  const page = await openPage((field, query) => field === "semantic_traversal"
    ? reply(answer(field, edit(servedTraversal({ kind: "sites" })[secondPage(query)], ...(secondPage(query) ? ["resources.0.depth", depth] : row)))) : gateway(field, query));
  const open = async (at, ...next) => { row = next; depth = at; await page.open("Installation tree"); };
  const tree = () => page.view.children[0].children.find((node) => node.tag === "ul");

  // SemReg leaves an edge that is not current out of the walk, so the charger is a second root.
  await open(0, "relations", undefined);
  assert.equal(page.notice.textContent, "");
  assert.equal(tree().children.length, 2);
  assert.ok(tree().children.every((item) => item.children.every((node) => node.tag !== "ul")));
  // The station item holds its button and, below the followed edge, the charger.
  await open(1, "relations.0.state", "qualified");
  assert.equal(page.notice.textContent, "");
  assert.equal(tree().children.length, 1);
  assert.ok(tree().children[0].children.some((node) => node.tag === "ul"));

  // A traversal gives only the relations that it follows, whatever the depth of the other end.
  const valid = page.view.children[0];
  for (const [state, coherence] of [...nonCurrent, ["rejected", "current"], ["current", "coherent"], ["qualified", "current"]]) {
    for (const at of [0, 1]) {
      await open(at, "relations.0.state", state, "relations.0.coherence", coherence);
      assert.equal(page.view.children[0], valid, `${state} ${coherence} at ${at}`);
      assert.equal(page.notice.textContent, refusedView, `${state} ${coherence} at ${at}`);
    }
  }
  // Only a lens relation has in_plane. On a traversal it would unnest the charger.
  await open(1, "relations.0.in_plane", false);
  assert.equal(page.view.children[0], valid);
  assert.equal(page.notice.textContent, refusedView);
});

test("served page shows a lens relation that is not current out of plane and never as current", async () => {
  let row;
  const page = await openPage((field, query) => field === "semantic_lens"
    ? reply(answer(field, edit(servedLens()[secondPage(query)], ...(secondPage(query) ? ["resources.0.depth", 0] : row)))) : gateway(field, query));
  for (const [state, coherence] of nonCurrent) {
    row = ["relations.0.state", state, "relations.0.coherence", coherence, "relations.0.in_plane", false];
    await page.open("lens.energy_flow");
    assert.equal(page.notice.textContent, "", `${state} ${coherence}`);
    assert.ok(page.view.text.includes(`${station} / ${charger} — evse.relation.asset_evse (`), `${state} ${coherence}`);
    assert.doesNotMatch(page.view.text, /\(current\)/, `${state} ${coherence}`);
    const valid = page.view.children[0];
    row = edit(row, "5", true);
    await page.open("lens.energy_flow");
    assert.equal(page.view.children[0], valid, `${state} ${coherence} in plane`);
    assert.equal(page.notice.textContent, refusedView, `${state} ${coherence} in plane`);
  }
});

test("served page calls a view partial for a frontier only when it leaves a relation unfollowed", async () => {
  // The charger is at the requested depth of this lens, and before that of the tree.
  let frontier;
  const page = await openPage((field, query) => {
    if (field === "semantic_element_catalog") return reply(answer(field, edit(servedCatalog(), "lenses.0.MaxDepth", 1)));
    const lens = field === "semantic_lens", at = lens ? "cut." : "";
    const record = (lens ? servedLens() : servedTraversal({ kind: "sites" }))[secondPage(query)];
    return reply(answer(field, edit(record, `${at}completeness`, "complete", `${at}not_included`, undefined, "frontier", secondPage(query) ? frontier : undefined)));
  });
  for (const [label, given, other] of [["Installation tree", "fanout_limit", "depth_limit"], ["lens.energy_flow", "depth_limit", "fanout_limit"]]) {
    frontier = undefined;
    await page.open(label);
    assert.equal(page.notice.textContent, "", label);
    assert.doesNotMatch(page.view.text, /Partial/, label);
    const valid = page.view.children[0];
    for (const reason of ["depth_limit", "fanout_limit"]) {
      for (const count of [0, undefined, null, -1, 0.5, "1"]) {
        frontier = [{ not_followed: count, reason, resource_id: charger }];
        await page.open(label);
        assert.equal(page.view.children[0], valid, `${label} ${reason} ${count}`);
        assert.equal(page.notice.textContent, refusedView, `${label} ${reason} ${count}`);
      }
    }
    frontier = [{ not_followed: 1, reason: other, resource_id: charger }];
    await page.open(label);
    assert.equal(page.view.children[0], valid, `${label} ${other}`);
    assert.equal(page.notice.textContent, refusedView, `${label} ${other}`);
    frontier = [{ not_followed: 1, reason: given, resource_id: charger }];
    await page.open(label);
    assert.equal(page.notice.textContent, "", `${label} ${given}`);
    assert.match(page.view.text, new RegExp(`^${label} Partial`), `${label} ${given}`);
  }
});

test("served page follows new continuations to the end and stops at a repeated one", async () => {
  // Every answer gives the next token of the list, and the read ends after the last.
  let tokens, reads;
  const third = "resource:surface:third";
  const page = await openPage((field, query) => {
    if (field === "semantic_element_catalog") return gateway(field, query);
    const lens = field === "semantic_lens", at = reads++;
    const [first, last] = lens ? servedLens() : servedTraversal({ kind: "sites" });
    const record = [first, last][at] ?? edit(first, `resources.0.${lens ? "resource." : ""}resource_id`, at === 2 ? third : `${third}:${at}`, "resources.0.depth", 1, "relations.0.to", at === 2 ? third : `${third}:${at}`);
    if (at > 0) assert.ok(query.includes(`cut_id:"${digest("cut")}",page_token:"${tokens[at - 1]}"`));
    return reply(answer(field, edit(record, "next_page", tokens[at])));
  });
  for (const label of ["Installation tree", "lens.energy_flow"]) {
    const open = async (...list) => { tokens = list; reads = 0; await page.open(label); };
    await open("pt1.second", "pt1.third");
    assert.equal(reads, 3, label);
    assert.equal(page.notice.textContent, "", label);
    for (const id of [station, charger, third]) assert.ok(page.view.text.includes(id), `${label} ${id}`);
    const valid = page.view.children[0];
    for (const list of [["pt1.second", "pt1.second"], ["pt1.second", "pt1.third", "pt1.third"], ["pt1.second", "pt1.third", "pt1.second"], ["pt1.second", "pt1.third", "pt1.fourth", "pt1.third"]]) {
      await open(...list);
      assert.equal(reads, list.length, `${label} ${list}`);
      assert.equal(page.view.children[0], valid, `${label} ${list}`);
      assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `${label} ${list}`);
    }
  }
});

test("served page shows no row of an asset that every page of the cut excludes", async () => {
  let change = (record) => record;
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? gateway(field, query)
    : reply(answer(field, change((field === "semantic_lens" ? servedLens() : servedTraversal({ kind: "sites" }))[secondPage(query)]))));
  const asset = servedTraversal()[0].members[0].asset_id, other = "asset:twin";
  const omitted = (id) => [{ asset_id: id, reason: "excluded" }];
  for (const [label, at] of [["Installation tree", ""], ["lens.energy_flow", "cut."]]) {
    // An excluded asset stays a member of the cut. The rows of the others are shown.
    const members = [...servedTraversal()[0].members, { asset_id: other, snapshot_id: digest("twin") }];
    const excluding = (id) => (record) => edit(record, `${at}members`, members, `${at}not_included`, omitted(id), ...(at ? [] : ["excluded", [id]]));
    change = excluding(other);
    await page.open(label);
    assert.equal(page.notice.textContent, "", label);
    assert.match(page.view.text, new RegExp(`Partial.* ${station} ${charger} .*\\(current\\)`), label);
    const valid = page.view.children[0];
    const refused = [["its own rows", excluding(asset)],
      ["its relation", (record) => record.relations ? edit(excluding(other)(record), "relations.0.asset_id", other) : excluding(other)(record)],
      ...(at ? ["facts", "services", "capabilities"].map((rows) => [`its ${rows}`, (record) => record[rows] ? edit(excluding(other)(record), `${rows}.0.asset_id`, other) : excluding(other)(record)])
        : [["its own rows without an omission", (record) => edit(record, "excluded", [asset])], ["an asset outside the cut", (record) => edit(record, "excluded", [other])]])];
    for (const [name, broken] of refused) {
      change = broken;
      await page.open(label);
      assert.equal(page.view.children[0], valid, `${label}: ${name}`);
      assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `${label}: ${name}`);
    }
  }
});

test("served page keeps the installation tree when a continuation gives a resource a negative depth", async () => {
  let depth = 1;
  const page = await openPage((field, query) => field === "semantic_traversal" && secondPage(query)
    ? reply(answer(field, edit(servedTraversal({ kind: "sites" })[1], "resources.0.depth", depth))) : gateway(field, query));
  await page.open("Installation tree");
  const valid = page.view.children[0];
  assert.equal(valid.children.find((node) => node.tag === "ul").children.length, 1);
  depth = -1;
  await page.open("Installation tree");
  assert.equal(page.view.children[0], valid);
  assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.");
});

test("served page refuses a catalog with a lens deeper than the traversal bound and reads the last valid depth", async () => {
  let depth = 32;
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? reply(answer(field, edit(servedCatalog(), "lenses.0.MaxDepth", depth))) : gateway(field, query));
  assert.equal(page.notice.textContent, "");
  depth = 33;
  await page.shell.refreshSemanticGraph();
  assert.equal(page.notice.textContent, "Semantic graph unavailable. The last valid view is unchanged.");
  await page.open("lens.energy_flow");
  assert.match(page.queries.at(-1), /depth:32,/);
  assert.equal(page.notice.textContent, "");
});

test("served page keeps a relation in its declared planes when a refreshed catalog names an undeclared plane", async () => {
  let planes = ["physical", "energy"];
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? reply(answer(field, edit(servedCatalog(), "entries.0.Planes", planes))) : gateway(field, query));
  await page.open("lens.energy_flow");
  await page.open(charger, page.view);
  const shown = page.view.text;
  assert.match(shown, / physical .*\(current\) energy .*\(current\)$/);
  for (planes of [["undeclared"], ["physical", "undeclared"]]) {
    const valid = page.view.children[0];
    await page.shell.refreshSemanticGraph();
    assert.equal(page.notice.textContent, "Semantic graph unavailable. The last valid view is unchanged.", planes.join());
    assert.equal(page.view.children[0], valid, planes.join());
    await page.open(charger, page.view);
    assert.equal(page.view.text, shown, planes.join());
  }
  // Declared planes are admitted again, beside the entry outside every plane.
  assert.ok(servedCatalog().entries.some((entry) => entry.Planes === null));
  planes = ["energy"];
  await page.shell.refreshSemanticGraph();
  assert.equal(page.notice.textContent, "");
});

test("served page keeps a relation in the physical plane when a refreshed catalog defines it twice", async () => {
  let entries = servedCatalog().entries;
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? reply(answer(field, edit(servedCatalog(), "entries", entries))) : gateway(field, query));
  await page.open("lens.energy_flow");
  await page.open(charger, page.view);
  const shown = page.view.text;
  assert.match(shown, / physical .*\(current\) energy .*\(current\)$/);
  const [served, ...others] = servedCatalog().entries, copy = edit(served, "Planes", ["energy"]);
  for (entries of [[served, ...others, copy], [copy, served, ...others]]) {
    await page.shell.refreshSemanticGraph();
    assert.equal(page.notice.textContent, "Semantic graph unavailable. The last valid view is unchanged.");
    await page.open(charger, page.view);
    assert.equal(page.view.text, shown);
  }
  // Another version, identifier or owner is another definition.
  entries = [served, ...others, edit(copy, "Ref.version", "2.0.0"), edit(copy, "Ref.id", "evse.relation.other"), edit(copy, "Ref.owner.pack.version", "2.0.0")];
  await page.shell.refreshSemanticGraph();
  assert.equal(page.notice.textContent, "");
  await page.open(charger, page.view);
  assert.equal(page.view.text, shown);
});

test("served page refuses pages that are not the one walk it requested and keeps the last valid view", async () => {
  let pages;
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? gateway(field, query) : reply(answer(field, pages[secondPage(query)])));
  const sites = () => servedTraversal({ kind: "sites" }), from = (resource) => servedTraversal({ kind: "resource", resource });
  const absent = "resource:surface:absent";
  // Each row edits the first page, the second page or both.
  const change = (records, first = [], second = []) => [first, second].map((row, at) => row.length ? edit(records[at], ...row) : records[at]);
  const views = [["Installation tree", sites, "", () => page.nav], ["energy", sites, "", () => page.nav], [charger, () => from(charger), "", () => page.view], ["lens.energy_flow", () => servedLens(), "resource.", () => page.nav]];
  pages = servedLens();
  await page.open("lens.energy_flow");
  for (const [label, records, at, root] of views) {
    const open = async (next) => { pages = next; await page.open(label, root()); };
    const id = `resources.0.${at}resource_id`, [first, second] = records();
    const firstID = at ? first.resources[0].resource.resource_id : first.resources[0].resource_id;
    await open(records());
    assert.equal(page.notice.textContent, "", label);
    const valid = page.view.children[0];
    const refused = {
      "a resource of the first page again": change(records(), [], [id, firstID]),
      "a resource of its own page again": change(records(), ["resources", [first.resources[0], first.resources[0]]]),
      "a resource again with another depth": change(records(), ["resources", [first.resources[0], edit(first.resources[0], "depth", 1)]]),
      "no root": change(records(), ["resources.0.depth", 1], ["resources.0.depth", 2]),
      "a gap in depth": change(records(), [], ["resources.0.depth", 2]),
      "a lower depth after a higher one": change(records(), ["resources", [first.resources[0], edit(first.resources[0], id.replace("resources.0.", ""), absent, "depth", 1)]], ["resources.0.depth", 0]),
      "a relation of the first page again": change(records(), [], ["relations", first.relations]),
      "a relation of its own page again": change(records(), ["relations", [first.relations[0], first.relations[0]]]),
      "a current relation to an absent resource": change(records(), [`relations.0.${firstID === station ? "to" : "from"}`, absent]),
      "a relation with no end on its page": change(records(), ["relations.0.from", absent, "relations.0.to", absent]),
      "no resource and no status on the first page": change(records(), ["resources", [], "relations", undefined]),
      "no resource on the second page": change(records(), [], ["resources", [], ...["frontier", "services", "capabilities", "facts"].flatMap((rows) => [rows, undefined])]),
      "two snapshots of one asset": [first, second].map((record) => { const path = at ? "cut.members" : "members", [member] = at ? record.cut.members : record.members; return edit(record, path, [member, { ...member, snapshot_id: digest("other snapshot") }]); }),
      "a frontier at an absent resource": change(records(), [], ["frontier", [{ not_followed: 1, reason: "depth_limit", resource_id: absent }]]),
    };
    if (at) for (const rows of ["services", "capabilities", "facts"]) refused[`one of the ${rows} again`] = change(records(), [], [rows, [second[rows][0], second[rows][0]]]);
    else {
      refused["a relation that the catalog does not have"] = change(records(), ["relations.0.definition.id", "evse.relation.other"]);
      refused["a relation of another kind of entry"] = change(records(), ["relations.0.definition", servedCatalog().entries[2].Ref]);
    }
    if (label === "energy") refused["a relation outside the requested plane"] = change(records(), ["relations.0.definition", servedCatalog().entries[1].Ref]);
    if (label === charger) {
      refused["another root"] = from(station).map((record) => ({ ...record, entry: { kind: "resource", resource: charger } }));
      refused["a second root"] = change(records(), [], ["resources.0.depth", 0]);
      refused["the requested resource below another root"] = change(records(), [id, station], [id, charger]);
    }
    for (const [name, broken] of Object.entries(refused)) {
      await open(broken);
      assert.equal(page.view.children[0], valid, `${label}: ${name}`);
      assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `${label}: ${name}`);
    }
    // Sites and lens roots may give many roots.
    if (label !== charger) {
      await open(change(records(), [], ["resources.0.depth", 0]));
      assert.equal(page.notice.textContent, "", label);
      assert.notEqual(page.view.children[0], valid, label);
    }
  }
  // A lens shows a relation that it does not follow, whose other end may be absent.
  const outside = ["relations", [servedLens()[0].relations[0], edit(servedLens()[0].relations[0], "to", absent, "coherence", "outside_cut", "in_plane", false)]];
  pages = change(servedLens(), outside);
  await page.open("lens.energy_flow");
  assert.equal(page.notice.textContent, "");
  assert.match(page.view.text, new RegExp(`${station} / ${absent} .*\\(outside_cut\\)`));
  const valid = page.view.children[0];
  pages = change(servedLens(), [...outside, "relations.1.from", absent]);
  await page.open("lens.energy_flow");
  assert.equal(page.view.children[0], valid);
  assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.");
});

test("served page reads a walk to the requested depth and refuses a deeper one", async () => {
  let depth;
  const chain = (record) => {
    const [row] = record.resources;
    const resources = Array.from({ length: depth + 1 }, (_, at) => row.resource ? edit(row, "resource.resource_id", `resource:chain:${at}`, "depth", at) : edit(row, "resource_id", `resource:chain:${at}`, "depth", at));
    const relations = resources.slice(1).map((_, at) => edit(record.relations[0], "from", `resource:chain:${at}`, "to", `resource:chain:${at + 1}`));
    return edit(record, "resources", resources, "relations", relations, "next_page", undefined);
  };
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? gateway(field, query)
    : reply(answer(field, chain((field === "semantic_lens" ? servedLens(query.match(/lens:"([^"]+)"/)[1]) : servedTraversal({ kind: "sites" }))[0]))));
  for (const [label, bound] of [["lens.energy_flow", 16], ["lens.electrical", 32], ["Installation tree", 32]]) {
    depth = bound;
    await page.open(label);
    assert.equal(page.notice.textContent, "", label);
    const valid = page.view.children[0];
    depth = bound + 1;
    await page.open(label);
    assert.equal(page.view.children[0], valid, label);
    assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", label);
  }
});

test("served page takes a depth limit only at the requested depth and a fan-out limit only before it", async () => {
  // A chain with one resource on each page. The frontier row is on the page of its resource.
  const id = (at) => `resource:chain:${at}`;
  let last, limit;
  const page = await openPage((field, query) => {
    if (field === "semantic_element_catalog") return gateway(field, query);
    const lens = query.match(/lens:"([^"]+)"/)?.[1], resource = query.match(/resource:"([^"]+)"/)?.[1], at = Number(query.match(/page_token:"pt1\.(\d+)"/)?.[1] ?? 0);
    const [record] = lens ? servedLens(lens) : servedTraversal(resource ? { kind: "resource", resource } : { kind: "sites" }), cut = lens ? "cut." : "";
    return reply(answer(field, edit(record, `${cut}completeness`, "complete", `${cut}not_included`, undefined, `resources.0.${lens ? "resource." : ""}resource_id`, id(at), "resources.0.depth", at,
      "relations", at < last ? [edit(record.relations[0], "from", id(at), "to", id(at + 1))] : undefined, "next_page", at < last ? `pt1.${at + 1}` : undefined,
      "frontier", limit?.[1] === at ? [{ not_followed: 1, reason: limit[0], resource_id: id(at) }] : undefined)));
  });
  for (const [label, bound, root] of [["lens.energy_flow", 16, () => page.nav], ["lens.electrical", 32, () => page.nav], ["Installation tree", 32, () => page.nav], [id(0), 32, () => page.view]]) {
    const open = async (depth, ...row) => { last = depth; limit = row.length ? row : undefined; await page.open(label, root()); };
    await open(bound);
    assert.equal(page.notice.textContent, "", label);
    assert.doesNotMatch(page.view.text, /Partial/, label);
    const valid = page.view.children[0];
    for (const row of [[bound, "depth_limit", 0], [bound, "depth_limit", 1], [bound, "depth_limit", bound - 1], [1, "depth_limit", 1], [bound - 1, "depth_limit", bound - 1], [bound, "fanout_limit", bound]]) {
      await open(...row);
      assert.equal(page.view.children[0], valid, `${label} ${row}`);
      assert.equal(page.notice.textContent, refusedView, `${label} ${row}`);
    }
    for (const row of [[bound, "depth_limit", bound], [bound, "fanout_limit", 0], [bound, "fanout_limit", bound - 1], [1, "fanout_limit", 1]]) {
      await open(...row);
      assert.equal(page.notice.textContent, "", `${label} ${row}`);
      assert.match(page.view.text, new RegExp(`^${label} Partial.*${id(row[0])}`), `${label} ${row}`);
    }
  }
});

test("served page gives a power fact only to a resource of its own asset on every page", async () => {
  // Two assets of one cut each hold a charger, on the second and on the third page.
  const twin = "resource:surface:two", member = { asset_id: "asset:instance:two", snapshot_id: digest("twin") };
  let change = {};
  const page = await openPage((field, query) => {
    if (field !== "semantic_lens") return gateway(field, query);
    const [first, second] = servedLens(), at = Number(query.match(/page_token:"pt1\.(\d+)"/)?.[1] ?? 0);
    const power = edit(second.facts[0], "asset_id", member.asset_id, "subject", twin, "key.dimensions.0.value.text", twin, "candidates.0.key.dimensions.0.value.text", twin, "candidates.0.value.quantity.number.coefficient", "7");
    const record = [edit(first, "relations", [first.relations[0], edit(first.relations[0], "to", twin)], "next_page", "pt1.1"), edit(second, "next_page", "pt1.2"),
      edit(second, "resources.0.asset_id", member.asset_id, "resources.0.resource.resource_id", twin, "facts", [power],
        ...["services", "capabilities"].flatMap((rows) => [`${rows}.0.asset_id`, member.asset_id, `${rows}.0.instance_id`, `${rows}:two`]), "services.0.resource", twin, "capabilities.0.service_instance", "services:two")][at];
    return reply(answer(field, edit(record, "cut.members", [...first.cut.members, member], ...(change[at] ?? []))));
  });
  const portal = servedContribution(), [resource] = portal.resources;
  portal.resources.push(edit(resource, "resource_id", twin, "source.asset_id", member.asset_id, "source.snapshot_id", member.snapshot_id, "source.projection.dispositions.0.source_keys.0.dimensions.0.value.text", twin));
  page.shell._admittedPortalCatalog = portal;
  const cards = () => page.view.children[0].children.at(-1).innerHTML;
  await page.open("lens.energy_flow");
  assert.equal(page.notice.textContent, "");
  const valid = page.view.children[0], shown = cards();
  assert.match(shown, new RegExp(`— ${charger}<.*Power: 0e0 unit.watt.*— ${twin}<.*Power: 7e0 unit.watt`));
  const held = servedLens()[0].cut.members[0].asset_id;
  for (change of [{ 1: ["facts.0.asset_id", member.asset_id] }, { 2: ["facts.0.asset_id", held] }, { 2: ["facts.0.subject", charger] }, { 2: ["facts.0.subject", charger, "facts.0.asset_id", held] },
    { 1: ["facts.0.asset_id", member.asset_id, "facts.0.candidates.0.value.quantity.number.coefficient", "5"] }]) {
    await page.open("lens.energy_flow");
    assert.equal(page.view.children[0], valid, JSON.stringify(change));
    assert.equal(cards(), shown, JSON.stringify(change));
    assert.equal(page.notice.textContent, refusedView, JSON.stringify(change));
  }
});

test("served page binds every fact, service and capability to its own resource on one page and across pages", async () => {
  // One asset holds a station and two chargers, and another asset holds a third charger.
  const [first, second] = servedLens(), other = { asset_id: "asset:instance:two", snapshot_id: digest("twin") }, held = first.cut.members[0].asset_id;
  const owned = [[charger, held, "0"], ["resource:surface:two", held, "5"], ["resource:surface:three", other.asset_id, "7"]];
  const ids = owned.map(([id]) => id);
  const capabilityIDs = ["evse.capability.read.evse", "evse.capability.set_supply", "evse.capability.set_target"];
  const qualifier = { id: "evse.dimension.measurement_type", value: { kind: "text", text: "energy" } };
  const rows = () => owned.map(([id, asset_id, coefficient], at) => {
    const named = [`capability:${at}`, `service:${at}`, `binding:${at}@fixture`], key = { ...second.facts[0].key, dimensions: [{ id: "evse.dimension.evse", value: { kind: "text", text: id } }] };
    return {
      relations: [edit(first.relations[0], "to", id)], resources: [edit(second.resources[0], "asset_id", asset_id, "resource.resource_id", id)],
      services: [edit(second.services[0], "asset_id", asset_id, "resource", id, "instance_id", named[1], "binding_id", named[2])],
      capabilities: [edit(second.capabilities[0], "asset_id", asset_id, "instance_id", named[0], "service_instance", named[1], "binding_id", named[2], "definition.id", capabilityIDs[at])],
      facts: [edit(second.facts[0], "asset_id", asset_id, "subject", id, "key", key, "candidates.0.key", key, "candidates.0.value.quantity.number.coefficient", coefficient)],
    };
  });
  let split, change;
  const lists = ["relations", "resources", "services", "capabilities", "facts"];
  const page = await openPage((field, query) => {
    if (field !== "semantic_lens") return gateway(field, query);
    const chargers = rows();
    change?.(chargers);
    const root = { ...first, cut: { ...first.cut, members: [...first.cut.members, other] }, relations: [], next_page: undefined };
    // The relation of a charger stands on the page of the station, which is its end with the lower depth.
    root.relations = chargers.flatMap((row) => row.relations);
    const pages = split ? [root, ...chargers.map((row) => ({ ...root, ...row, relations: undefined }))]
      : [{ ...root, ...Object.fromEntries(lists.slice(1).map((list) => [list, [...(list === "resources" ? root.resources : []), ...chargers.flatMap((row) => row[list])]])) }];
    const at = Number(query.match(/page_token:"pt1\.(\d+)"/)?.[1] ?? 0);
    return reply(answer(field, { ...pages[at], ...(at + 1 < pages.length ? { next_page: `pt1.${at + 1}` } : {}) }));
  });
  const portal = servedContribution(), [resource] = portal.resources;
  portal.resources = owned.map(([id, asset_id], at) => edit(resource, "resource_id", id, "source.asset_id", asset_id, "source.snapshot_id", at === 2 ? other.snapshot_id : resource.source.snapshot_id,
    "source.projection.dispositions.0.source_keys", rows().map((row) => row.facts[0].key)));
  page.shell._admittedPortalCatalog = portal;
  const cards = () => page.view.children[0].children.at(-1).innerHTML;
  const values = new RegExp(owned.map(([id, , coefficient]) => `— ${id}<.*Power: ${coefficient}e0 unit.watt`).join(".*"));
  const tree = `Capability tree ${ids.map((id, at) => `${id} ${capabilityIDs[at]}`).join(" ")} Relations`;
  const rekey = (fact, dimensions) => { fact.key = { ...fact.key, dimensions }; fact.candidates[0].key = fact.key; };
  const refused = {
    "a fact at another resource of its asset": ([one]) => { one.facts[0].subject = ids[1]; },
    "a fact at the station of its asset": ([one]) => { one.facts[0].subject = station; },
    "a fact at a resource of another asset": ([one]) => { Object.assign(one.facts[0], { subject: ids[2], asset_id: other.asset_id }); },
    "a fact key that names another resource": ([one]) => rekey(one.facts[0], [{ id: "evse.dimension.evse", value: { kind: "text", text: ids[1] } }]),
    "a fact key without its subject": ([one]) => rekey(one.facts[0], []),
    "a fact key that names its subject in another dimension": ([one]) => rekey(one.facts[0], [{ id: "evse.dimension.measurement_type", value: { kind: "text", text: charger } }]),
    "a fact key with two subjects": ([one]) => rekey(one.facts[0], [charger, ids[1]].map((text) => ({ id: "evse.dimension.evse", value: { kind: "text", text } }))),
    "a fact that the catalog does not have": ([one]) => { one.facts[0].key = one.facts[0].candidates[0].key = { ...one.facts[0].key, fact_id: "evse.other" }; },
    "a service at a resource of another asset": ([one]) => { one.services[0].resource = ids[2]; },
    "a service with the asset of another resource": ([one]) => { one.services[0].asset_id = other.asset_id; },
    "a service and its capability with the asset of another resource": ([one]) => { one.services[0].asset_id = one.capabilities[0].asset_id = other.asset_id; },
    "a service at a resource of another kind": ([one]) => { one.services[0].resource = station; },
    "a service that the catalog does not have": ([one]) => { one.services[0].definition.id = "evse.service.other"; },
    "a capability of a service of another asset": ([one]) => { one.capabilities[0].service_instance = "service:2"; },
    "a capability with another asset than its service": ([one]) => { one.capabilities[0].asset_id = other.asset_id; },
    "a capability of a service with another source path": ([one]) => { one.capabilities[0].service_instance = "service:1"; },
    "a capability with another source epoch than its service": ([one]) => { one.capabilities[0].source_epoch_id = "incarnation.fixture.2"; },
  };
  for (split of [false, true]) {
    change = undefined;
    await page.open("lens.energy_flow");
    assert.equal(page.notice.textContent, "", `split=${split}`);
    assert.match(cards(), values);
    assert.ok(page.view.text.includes(tree), page.view.text);
    const valid = page.view.children[0], shown = cards();
    for (const [label, broken] of Object.entries(refused)) {
      change = broken;
      await page.open("lens.energy_flow");
      assert.equal(page.view.children[0], valid, `split=${split}: ${label}`);
      assert.equal(cards(), shown, `split=${split}: ${label}`);
      assert.equal(page.notice.textContent, refusedView, `split=${split}: ${label}`);
    }
    // Valid rows: another dimension beside the subject, a second service of one kind, and a service for classes of resources.
    const again = (row, id) => { row.services.push({ ...row.services[0], instance_id: "service:again" }); row.capabilities.push(edit(row.capabilities[0], "instance_id", "capability:again", "service_instance", "service:again", "definition.id", id)); };
    const equipmentDefinition = (id) => {
      const { Ref } = servedCatalog().entries.find((entry) => entry.Ref.id === id);
      return { id, pack: Ref.owner.pack, version: Ref.version };
    };
    for (const [label, admitted, text] of [
      ["a dimension after the subject", ([one]) => rekey(one.facts[0], [...one.facts[0].key.dimensions, qualifier]), tree],
      ["a dimension before the subject", ([one]) => rekey(one.facts[0], [{ ...qualifier, id: "evse.dimension.connector" }, ...one.facts[0].key.dimensions]), tree],
      ["another fact with a qualifier", ([one]) => {
        const [fact] = one.facts, id = "evse.accuracy.measured";
        const dimensions = [{ ...fact.key.dimensions[0], id: "evse.dimension.meter" }, qualifier];
        const key = { ...fact.key, fact_id: id, dimensions };
        one.facts.push(edit(fact, "definition.id", id, "key", key, "candidates.0.key", key, "candidates.0.value", { kind: "boolean", boolean: false }));
      }, tree],
      ["two services of one kind", ([one]) => again(one, "evse.capability.set_evse_mode"), `${charger} ${capabilityIDs[0]} evse.capability.set_evse_mode ${ids[1]} ${capabilityIDs[1]}`],
      ["a service for classes of resources", ([one]) => {
        one.services[0].definition = equipmentDefinition("equipment.service.resource");
        one.capabilities[0].definition = equipmentDefinition("equipment.capability.read.resource");
      }, tree.replace(capabilityIDs[0], "equipment.capability.read.resource")],
    ]) {
      change = admitted;
      await page.open("lens.energy_flow");
      assert.equal(page.notice.textContent, "", `split=${split}: ${label}`);
      assert.ok(page.view.text.includes(text), `split=${split}: ${label}: ${page.view.text}`);
    }
    // An instance identifier is unique in one asset only, so two assets may use the same one.
    change = ([one, , three]) => { three.services[0].instance_id = three.capabilities[0].service_instance = one.services[0].instance_id; };
    await page.open("lens.energy_flow");
    assert.equal(page.notice.textContent, "", `split=${split}`);
    assert.ok(page.view.text.includes(tree), `split=${split}: ${page.view.text}`);
  }
});

test("served page keeps the working navigation when a refreshed catalog cannot give the installation tree", async () => {
  let row = [];
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? reply(answer(field, row.length ? edit(servedCatalog(), ...row) : servedCatalog())) : gateway(field, query));
  const buttons = page.nav.children, all = 'planes:["physical","energy","hydraulic","control","diagnostic","provenance"]';
  for (row of [["planes", [], "lenses", [], "entries", []], ["planes", servedCatalog().planes.filter(({ ID }) => ID !== "hydraulic")], ["entries", [], "lenses", []], ["entries", [servedCatalog().entries[2]], "lenses", []]]) {
    await page.shell.refreshSemanticGraph();
    assert.equal(page.notice.textContent, "Semantic graph unavailable. The last valid view is unchanged.", name(row));
    assert.equal(page.nav.children, buttons, name(row));
    for (const label of ["Installation tree", "lens.energy_flow", "energy"]) {
      await page.open(label);
      assert.equal(page.notice.textContent, "", `${name(row)} ${label}`);
      assert.match(page.view.text, new RegExp(`^${label} .*${charger}`), `${name(row)} ${label}`);
      if (label === "Installation tree") assert.ok(page.queries.at(-1).includes(all), name(row));
    }
  }
  // SemReg sets no minimum for lenses. Without one the tree and the planes stay.
  row = ["lenses", []];
  await page.shell.refreshSemanticGraph();
  assert.equal(page.notice.textContent, "");
  assert.deepEqual(page.nav.children.map((button) => button.textContent), ["Installation tree", ...servedCatalog().planes.map(({ ID }) => ID)]);
  await page.open("Installation tree");
  assert.equal(page.notice.textContent, "");
  assert.ok(page.queries.at(-1).includes(all));
});

test("served page keeps a relation in its planes when a refreshed catalog breaks its kind and admits every kind of SemReg", async () => {
  let row = [];
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? reply(answer(field, row.length ? edit(servedCatalog(), ...row) : servedCatalog())) : gateway(field, query));
  await page.open("lens.energy_flow");
  await page.open(charger, page.view);
  const shown = page.view.text;
  assert.match(shown, / physical .*\(current\) energy .*\(current\)$/);
  for (row of [["entries.0.ElementKind", "relatoin"], ["entries.0.ElementKind", "fact"], ["entries.0.Planes", null], ["entries.0.Ref.owner.repository", "fixture"]]) {
    const valid = page.view.children[0];
    await page.shell.refreshSemanticGraph();
    assert.equal(page.notice.textContent, "Semantic graph unavailable. The last valid view is unchanged.", name(row));
    assert.equal(page.view.children[0], valid, name(row));
    await page.open(charger, page.view);
    assert.equal(page.view.text, shown, name(row));
  }
  const native = { id: "native.fixture.extension", owner: { kind: "native", repository: "fixture" }, version: "1.0.0" };
  for (row of [...["resource_kind", "dimension", "service", "fact", "capability", "operation", "effect_rule", "evidence_state", "lifecycle_state", "event"].map((kind) => ["entries.2.ElementKind", kind]),
    ["entries.2.Disposition", "unknown", "entries.2.Ref", native], ["entries.2.Planes", []]]) {
    await page.shell.refreshSemanticGraph();
    assert.equal(page.notice.textContent, "", name(row));
  }
});

test("served page shows the entry status of an empty walk and refuses one that SemReg does not give", async () => {
  let status;
  const page = await openPage((field, query) => field === "semantic_element_catalog" ? gateway(field, query)
    : reply(answer(field, edit((field === "semantic_lens" ? servedLens() : servedTraversal({ kind: "sites" }))[0], "resources", [], "relations", undefined, "next_page", undefined, "entry_status", status))));
  for (const [label, given, other] of [["Installation tree", "no_site", "no_lens_root"], ["lens.energy_flow", "no_lens_root", "no_site"]]) {
    status = given;
    await page.open(label);
    assert.equal(page.notice.textContent, "", label);
    assert.ok(page.view.text.includes(given), label);
    const valid = page.view.children[0];
    for (status of [other, `${given}s`, "", null]) {
      await page.open(label);
      assert.equal(page.view.children[0], valid, `${label} ${status}`);
      assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `${label} ${status}`);
    }
  }
});

test("served page refuses an entry status on a page that is not the only one or has rows", async () => {
  let change = () => [];
  const page = await openPage((field, query) => {
    if (field === "semantic_element_catalog") return gateway(field, query);
    const records = field === "semantic_lens" ? servedLens() : servedTraversal({ kind: "sites" }), row = change(secondPage(query));
    return reply(answer(field, row.length ? edit(records[secondPage(query)], ...row) : records[secondPage(query)]));
  });
  for (const [label, status] of [["Installation tree", "no_site"], ["lens.energy_flow", "no_lens_root"]]) {
    const empty = ["resources", [], ...["relations", "services", "capabilities", "facts", "frontier"].flatMap((rows) => [rows, undefined]), "entry_status", status];
    change = () => [];
    await page.open(label);
    assert.equal(page.notice.textContent, "", label);
    const valid = page.view.children[0];
    for (const [name, broken] of [["a continuation follows", (at) => at ? ["resources.0.depth", 0] : empty], ["an earlier page has resources", (at) => at ? empty : ["relations", undefined]],
      ["no status", () => [...empty, "next_page", undefined, "entry_status", undefined]],
      ["a relation", () => [...empty, "next_page", undefined, "relations", servedLens()[0].relations.map((relation) => label === "Installation tree" ? edit(relation, "in_plane", undefined) : relation)]],
      ["a frontier", () => [...empty, "next_page", undefined, "frontier", servedTraversal()[1].frontier]]]) {
      change = broken;
      await page.open(label);
      assert.equal(page.view.children[0], valid, `${label}: ${name}`);
      assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `${label}: ${name}`);
    }
    change = () => [...empty, "next_page", undefined];
    await page.open(label);
    assert.equal(page.notice.textContent, "", label);
    assert.ok(page.view.text.includes(status), label);
  }
});

test("served page calls a lens partial only for an omission of its cut and refuses a misplaced one", async () => {
  let change = () => [];
  const complete = ["cut.completeness", "complete", "cut.not_included", undefined];
  const page = await openPage((field, query) => field === "semantic_lens"
    ? reply(answer(field, edit(servedLens()[secondPage(query)], ...complete, ...change(secondPage(query))))) : gateway(field, query));
  await page.open("lens.energy_flow");
  assert.equal(page.notice.textContent, "");
  assert.doesNotMatch(page.view.text, /Partial/);
  const valid = page.view.children[0];
  for (const at of [0, 1]) {
    for (const row of omissionEdits) {
      change = (index) => index === at ? row : [];
      await page.open("lens.energy_flow");
      assert.equal(page.view.children[0], valid, `page ${at + 1}: ${name(row)}`);
      assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `page ${at + 1}: ${name(row)}`);
    }
  }
  // The same excluded list on both pages agrees between them and is still misplaced.
  const members = [...servedLens()[0].cut.members, { asset_id: "asset:twin", snapshot_id: digest("twin") }];
  for (const [excluded, refused] of [[undefined, false], [["asset:twin"], true]]) {
    const before = page.view.children[0];
    change = () => ["cut.members", members, "cut.excluded", excluded];
    await page.open("lens.energy_flow");
    assert.equal(page.view.children[0] === before, refused);
    assert.equal(page.notice.textContent, refused ? "Semantic graph view unavailable. The last valid view is unchanged." : "");
    assert.doesNotMatch(page.view.text, /Partial/);
  }
  change = () => ["cut.completeness", "partial", "cut.not_included", [omission]];
  await page.open("lens.energy_flow");
  assert.equal(page.notice.textContent, "");
  assert.match(page.view.text, /^lens.energy_flow Partial/);
});

test("served page shows an optional parent correlation and keeps the provenance when a continuation breaks it", async () => {
  let last;
  const page = await openPage((field, query) => field === "semantic_lens" && secondPage(query) ? reply(answer(field, last)) : gateway(field, query));
  page.shell._admittedPortalCatalog = servedContribution();
  const open = async (parent) => {
    last = edit(servedLens()[1], `${candidateAt}causal`, edit(causal(), "parent_correlation_id", parent));
    await page.open("lens.energy_flow");
    return page.view.children[0].children.at(-1).innerHTML;
  };
  assert.match(await open(undefined), /correlation:fixture/);
  assert.equal(page.notice.textContent, "");
  const shown = await open("correlation:parent");
  assert.match(shown, /correlation:parent/);
  assert.equal(page.notice.textContent, "");
  const valid = page.view.children[0];
  for (const parent of [17, null, ""]) {
    assert.equal(await open(parent), shown, JSON.stringify(parent));
    assert.equal(page.view.children[0], valid, JSON.stringify(parent));
    assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", JSON.stringify(parent));
  }
});

test("served page navigates with the last admitted catalog after and during a refresh", async () => {
  let refresh;
  const page = await openPage((field, query) => (field === "semantic_element_catalog" && refresh?.()) || gateway(field, query));
  const shown = async (label, root) => {
    await page.open(label, root);
    assert.equal(page.notice.textContent, "", label);
    assert.equal(page.view.attributes["aria-busy"], "false", label);
    assert.match(page.view.text, new RegExp(`^${label} `));
  };
  await shown("lens.energy_flow");
  const retained = page.view.children[0];

  // A refused refresh keeps the navigation and the view, and both still work.
  refresh = () => reply({});
  await page.shell.refreshSemanticGraph();
  assert.equal(page.notice.textContent, "Semantic graph unavailable. The last valid view is unchanged.");
  assert.equal(page.view.children[0], retained);
  await shown("lens.electrical");
  await shown(charger, page.view);

  // A view opened while a refresh is pending is shown, whatever the refresh gives.
  for (const outcome of [reply({}), undefined]) {
    let settle;
    refresh = () => new Promise((resolve) => { settle = resolve; });
    const pending = page.shell.refreshSemanticGraph();
    await shown("lens.energy_flow");
    settle(outcome ?? reply(answer("semantic_element_catalog", servedCatalog())));
    await pending;
    assert.equal(page.view.attributes["aria-busy"], "false");
    assert.match(page.view.text, /^lens.energy_flow /);
    await shown("lens.electrical");
  }

  // The buttons of the retained view read with the refreshed catalog.
  const other = digest("other catalog");
  refresh = () => reply(answer("semantic_element_catalog", { ...servedCatalog(), digest: other }));
  const traversal = servedTraversal({ kind: "resource", resource: charger }).map((record) => ({ ...record, catalog: other }));
  await page.shell.refreshSemanticGraph();
  const context = page.context, read = context.fetch;
  context.fetch = async (url, init) => /semantic_traversal/.test(init.body) ? reply(answer("semantic_traversal", traversal[secondPage(JSON.parse(init.body).query)])) : read(url, init);
  await shown(charger, page.view);
});

test("served page drops a view that is still loading when a refreshed catalog is admitted", async () => {
  let held, hold = false;
  const page = await openPage((field, query) => hold ? new Promise((resolve) => { held.set(field, () => resolve(gateway(field, query))); }) : gateway(field, query));
  await page.open("lens.energy_flow");
  const valid = page.view.children[0];
  held = new Map(); hold = true;
  const pending = page.shell.refreshSemanticGraph();
  page.nav.children[0].click();
  assert.equal(page.view.attributes["aria-busy"], "true");
  held.get("semantic_element_catalog")();
  await pending;
  assert.equal(page.view.attributes["aria-busy"], "false");
  assert.equal(page.notice.textContent, "");
  hold = false;
  held.get("semantic_traversal")();
  await new Promise(setImmediate);
  assert.equal(page.view.children[0], valid);
  assert.equal(page.notice.textContent, "");
  await page.open("Installation tree");
  assert.match(page.view.text, /^Installation tree /);
});

test("served page admits in a lens only the relations that the lens follows and keeps the last valid view", async () => {
  // lens.electrical names its relations, and the other two follow every relation of their planes.
  const [feeds, relays] = servedCatalog().entries.map((entry) => entry.Ref);
  const inEnergy = edit(feeds, "id", "evse.relation.other");
  const catalog = edit(servedCatalog(), "entries", [...servedCatalog().entries, edit(servedCatalog().entries[0], "Ref", inEnergy, "Planes", ["energy"])]);
  let relations;
  const page = await openPage((field, query) => {
    if (field === "semantic_element_catalog") return reply(answer(field, catalog));
    const at = secondPage(query), record = servedLens(query.match(/lens:"([^"]+)"/)[1])[at];
    return reply(answer(field, at ? record : edit(record, "relations", relations)));
  });
  const [served] = servedLens()[0].relations;
  for (const [lens, followed, refused] of [["lens.energy_flow", [feeds, inEnergy], [relays]], ["lens.electrical", [feeds], [inEnergy, relays]], ["lens.equipment_composition", [feeds], [inEnergy, relays]]]) {
    for (const definition of followed) {
      relations = [edit(served, "definition", definition)];
      await page.open(lens);
      assert.equal(page.notice.textContent, "", `${lens} ${definition.id}`);
      assert.ok(page.view.text.endsWith(`${station} → ${charger} — ${definition.id} (current)`), `${lens} ${definition.id}`);
    }
    // A lens also gives a relation of any definition that is not current, and does not follow it.
    for (const definition of [feeds, inEnergy, relays]) {
      relations = [served, edit(served, "definition", definition, "from", charger, "to", station, "state", "candidate", "in_plane", false)];
      await page.open(lens);
      assert.equal(page.notice.textContent, "", `${lens} ${definition.id} candidate`);
      assert.ok(page.view.text.includes(`${charger} / ${station} — ${definition.id} (candidate)`), `${lens} ${definition.id} candidate`);
    }
    const valid = page.view.children[0];
    for (const definition of [...refused, edit(feeds, "version", "2.0.0"), servedCatalog().entries[2].Ref]) {
      for (relations of [[edit(served, "definition", definition)], [served, edit(served, "definition", definition)]]) {
        await page.open(lens);
        assert.equal(page.view.children[0], valid, `${lens} ${definition.id}`);
        assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `${lens} ${definition.id}`);
      }
    }
  }
});

test("served page uses the owner walk and refuses broken references", async () => {
  // Each walk lists resources as [name, depth] and current relations as [from, to]. The
  // rows of a resource are on its page, and a relation is on the page of its nearer end.
  let walk;
  const id = (name) => `resource:walk:${name}`;
  const records = (field, entry) => {
    const lens = field === "semantic_lens", [first] = lens ? servedLens(entry) : servedTraversal(entry), [served] = first.relations;
    const { resources, relations, frontier = [], candidates = [] } = walk, depth = new Map(resources);
    const row = (state) => ([from, to]) => edit(served, "from", id(from), "to", id(to), ...(state ? ["state", state, ...(lens ? ["in_plane", false] : [])] : []));
    const nearer = ([from, to]) => (depth.get(to) ?? Infinity) < depth.get(from) ? to : from;
    return resources.map(([name, at], index) => edit(first, "resources", [edit(first.resources[0], lens ? "resource.resource_id" : "resource_id", id(name), "depth", at)],
      "relations", [...relations.filter((pair) => nearer(pair) === name).map(row()), ...candidates.filter((pair) => nearer(pair) === name).map(row("candidate"))],
      "frontier", frontier.filter(([at]) => at === name).map(([, reason]) => ({ resource_id: id(name), reason, not_followed: 1 })),
      "next_page", index + 1 < resources.length ? `pt1.${index + 1}` : undefined));
  };
  const page = await openPage((field, query) => {
    if (field === "semantic_element_catalog") return gateway(field, query);
    const resource = query.match(/resource:"([^"]+)"/)?.[1], lens = query.match(/lens:"([^"]+)"/)?.[1];
    return reply(answer(field, records(field, field === "semantic_lens" ? lens : resource ? { kind: "resource", resource } : { kind: "sites" })[Number(query.match(/page_token:"pt1\.(\d+)"/)?.[1] ?? 0)]));
  });
  const root = ["a", 0], pair = [root, ["b", 1]], chain = [...pair, ["c", 2]];
  const legal = { "one root": { resources: [root], relations: [] }, "two roots": { resources: [root, ["b", 0]], relations: [["a", "b"]] },
    "a chain": { resources: chain, relations: [["a", "b"], ["b", "c"]] },
    "a diamond with a loop": { resources: [root, ["b", 1], ["c", 1], ["d", 2]], relations: [["a", "b"], ["a", "c"], ["b", "d"], ["c", "d"], ["b", "b"]] },
    "a walk that a limit stopped": { resources: pair, relations: [["a", "b"]], frontier: [["b", "fanout_limit"], ["a", "fanout_limit"]] } };
  // The owner supplies depth and frontier. The displayed relations do not determine either.
  const evaluated = { "no relation to the previous depth": { resources: pair, relations: [] },
    "an edge past the next depth": { resources: chain, relations: [["a", "b"], ["b", "c"], ["a", "c"]] } };
  // A lens shows a candidate that it does not follow. A traversal gives none.
  const beside = { "a candidate beside the walk": { resources: chain, relations: [["a", "b"], ["b", "c"]], candidates: [["a", "c"]] } };
  const refused = { "a followed relation to a missing resource": { resources: pair, relations: [["a", "b"], ["a", "absent"]] },
    "a depth frontier at the root": { ...evaluated["an edge past the next depth"], frontier: [["a", "depth_limit"]] } };
  const backward = { "an edge toward the root": { resources: pair, relations: [["b", "a"]] },
    "a fan-out limit": { resources: chain, relations: [["a", "b"], ["b", "c"], ["c", "a"]], frontier: [["a", "fanout_limit"]] } };
  walk = legal["one root"];
  await page.open("lens.energy_flow");
  const opener = page.view;
  for (const label of ["Installation tree", "energy", "lens.energy_flow", "lens.electrical", id("a")]) {
    const open = async (next) => { walk = next; await page.open(label, label === id("a") ? opener : page.nav); };
    const lens = label.startsWith("lens.");
    for (const [name, next] of Object.entries({ ...legal, ...evaluated, ...backward, ...(lens ? beside : {}) })) {
      if (label === id("a") && name === "two roots") continue;
      await open(next);
      assert.equal(page.notice.textContent, "", `${label}: ${name}`);
      for (const [resource] of next.resources) assert.ok(page.view.text.includes(id(resource)), `${label}: ${name} ${resource}`);
    }
    const valid = page.view.children[0];
    for (const [name, next] of Object.entries({ ...refused, ...(lens ? {} : beside) })) {
      await open(next);
      assert.equal(page.view.children[0], valid, `${label}: ${name}`);
      assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `${label}: ${name}`);
    }
  }
});

test("served page refuses a continuation with other omissions than its lens and keeps the excluded assets of a traversal", async () => {
  let changes = [[], []];
  const page = await openPage((field, query) => {
    if (field === "semantic_element_catalog") return gateway(field, query);
    const at = secondPage(query), record = (field === "semantic_lens" ? servedLens() : servedTraversal({ kind: "sites" }))[at];
    return reply(answer(field, changes[at].length ? edit(record, ...changes[at]) : record));
  });
  const [{ asset_id: held, snapshot_id }] = servedLens()[0].cut.members, twin = { asset_id: "asset:twin", snapshot_id: digest("twin") };
  const excluded = { asset_id: twin.asset_id, reason: "excluded" };
  for (const [label, at] of [["lens.energy_flow", "cut."], ["Installation tree", ""]]) {
    const lens = at !== "";
    const omit = (...rows) => [`${at}members`, [{ asset_id: held, snapshot_id }, twin], `${at}not_included`, rows.length ? rows : undefined];
    const open = async (...next) => { changes = next; await page.open(label); };
    await open(omit(excluded), omit(excluded));
    assert.equal(page.notice.textContent, "", label);
    const valid = page.view.children[0];
    // The charger, its service and its capability belong to the asset that the first page excludes.
    const twinRows = ["resources.0.asset_id", twin.asset_id, ...(lens ? ["services", "capabilities", "facts"].flatMap((rows) => [`${rows}.0.asset_id`, twin.asset_id]) : [])];
    const refused = { "a dropped exclusion": [omit(excluded), omit()], "a dropped exclusion with its rows": [omit(excluded), [...omit(), ...twinRows]], "a new exclusion": [omit(), omit(excluded)],
      "another reason with its rows": [omit(excluded), [...omit({ asset_id: "asset:omitted", reason: "excluded" }), ...twinRows]] };
    // A traversal token binds no omission, so its next page may come from a new capture of the cut.
    const recaptured = { "a new omission": [omit(), omit(omission)], "a resolved omission": [omit(omission), omit()], "another omission reason": [omit(omission), omit({ ...omission, reason: "publication_withheld" })],
      "a new omission beside an exclusion": [omit(excluded), omit(omission, excluded)] };
    for (const [name, next] of Object.entries(lens ? { ...refused, ...recaptured } : refused)) {
      await open(...next);
      assert.equal(page.view.children[0], valid, `${label}: ${name}`);
      assert.equal(page.notice.textContent, "Semantic graph view unavailable. The last valid view is unchanged.", `${label}: ${name}`);
    }
    if (!lens) for (const [name, next] of Object.entries(recaptured)) {
      await open(...next);
      assert.equal(page.notice.textContent, "", `${label}: ${name}`);
      assert.match(page.view.text, /Partial/, `${label}: ${name}`);
    }
    // A new read of the same cut may give other omissions than the view before it.
    for (const rows of [[omission], [excluded], []]) {
      await open(omit(...rows), omit(...rows));
      assert.equal(page.notice.textContent, "", `${label}: ${rows.length}`);
    }
  }
});
