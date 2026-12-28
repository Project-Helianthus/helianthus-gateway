import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import vm from "node:vm";

export function graphHarness(bundle = "../src/app.js", globals = {}) {
  class Node {
    constructor(tag) { this.tag = tag; this.children = []; this.attributes = {}; }
    append(node) { this.children.push(node); }
    setAttribute(key, value) { this.attributes[key] = value; }
    replaceChildren(...nodes) { this.children = nodes; }
    addEventListener(name, callback) { this[name] = callback; }
    get text() { return [this.textContent, ...this.children.map((node) => node.text)].filter(Boolean).join(" "); }
  }
  const context = vm.createContext({ HTMLElement: class {}, customElements: { define() {} }, document: { createElement: (tag) => new Node(tag) }, ...globals });
  vm.runInContext(readFileSync(new URL(bundle, import.meta.url), "utf8"), context);
  return { context, node: () => new Node("root") };
}

// The page of the served bundle, with its graph panel and the GraphQL endpoint
// that the bootstrap would give it.
export function servedGraphPage(fetch, endpoint = "/graphql") {
  const { context, node } = graphHarness("../../static/assets/app.js", { fetch, AbortController, setTimeout, clearTimeout });
  const [nav, view, notice] = [node(), node(), node()];
  const panel = { "semantic-graph-nav": nav, "semantic-graph-view": view, "semantic-graph-notice": notice };
  const shell = vm.runInContext("new PortalShell()", context);
  shell.querySelector = (selector) => panel[selector.match(/^\[data-role="(.+)"\]$/)?.[1]] ?? null;
  shell._semanticGraphqlEndpoint = endpoint;
  return { context, shell, nav, view, notice };
}

export const definition = { owner: { kind: "pack", pack: { id: "fixture.additional", version: "2.4.1" } }, id: "fixture.relation", version: "1.1.0" };
export const catalog = { digest: "catalog", planes: [{ id: "fixture.plane" }], lenses: [{ id: "fixture.lens", max_depth: 7 }], entries: [{ element_kind: "relation", ref: definition, planes: ["fixture.plane"] }] };
export const relation = { definition, from: "resource:site", to: "resource:extra", state: "qualified", coherence: "coherent", in_plane: true };

// Synthetic records in the serialized form of the gateway: a composed host with
// two charging stations answered these reads, one resource to a page. Only the
// rows and members that the reads need are kept. Digests are computed here.
export const digest = (label) => `sha256:${createHash("sha256").update(label).digest("hex")}`;
const pack = { id: "helianthus.pack.evse", version: "1.0.0" };
const admission = { Arm: "accepted_pack", Evidence: ["api/v1/packs/evse-v1.md"], ResearchReport: "" };
const element = (row) => ({ Admission: admission, Capability: null, Dimension: null, Disposition: "member", EffectRule: null, Event: null, Fact: null,
  KernelState: null, Operation: null, Presentation: null, Reason: "", Relation: null, ResourceKind: null, Service: null, Tracking: "", ...row });
const feeds = { id: "evse.relation.asset_evse", owner: { kind: "pack", pack }, version: "1.0.0" };
const core = (id) => ({ id, owner: { contract: "helianthus.semantic.kernel/v1", kind: "core" }, version: "1.0.0" });
export const servedCatalog = () => ({
  digest: digest("catalog"),
  entries: [
    element({ ElementKind: "relation", Planes: ["physical", "energy"], Ref: feeds, Relation: { BasisClasses: ["configuration"], Cardinality: "one_to_many", CoreType: "contains" } }),
    element({ ElementKind: "relation", Planes: ["provenance"], Ref: core("relation.relays") }),
    element({ Disposition: "unsupported", ElementKind: "presentation", Planes: null, Presentation: { Target: "projection_vocabulary" }, Reason: "catalog.reason.target_presentation", Ref: core("kernel.item_kind") }),
  ],
  field_metadata: [],
  lenses: [
    { ID: "lens.energy_flow", MaxDepth: 16, Planes: ["energy"], Question: "Where does energy flow?", Relations: null, RootKinds: ["resource.charging_station"] },
    { ID: "lens.electrical", MaxDepth: 0, Planes: ["energy"], Question: "What is connected?", Relations: [feeds], RootKinds: ["resource.charging_station"] },
    { ID: "lens.equipment_composition", MaxDepth: 8, Planes: ["physical"], Question: "What is part of what?", Relations: null, RootKinds: ["resource.equipment"] },
  ],
  planes: ["physical", "energy", "provenance"].map((ID) => ({ Admission: admission, ID, Question: "What exists?" })),
  status: "accepted",
});

const asset = "asset:instance:one";
export const station = "resource:surface:station:one";
export const charger = "resource:surface:one";
const service = "service:resource:surface:one@fixture";
const cut = () => ({ completeness: "partial", cut_id: digest("cut"), members: [{ asset_id: asset, snapshot_id: digest("snapshot") }],
  not_included: [{ asset_id: "asset:omitted", reason: "source_unavailable" }] });
const stationCharger = { asset_id: asset, coherence: "coherent", definition: feeds, from: station, state: "qualified", to: charger };
const published = { asset_id: asset, availability: "available", binding_id: "binding:surface@fixture", driver_generation: "1", qualification: "qualified", revision: "1", source_epoch_id: "incarnation.fixture.1" };

export const servedLens = (lens = "lens.energy_flow") => {
  const page = (row) => ({ catalog: digest("catalog"), contract: "helianthus.semantic.lens-result/v1", cut: cut(), entry: { kind: "lens_roots", lens }, lens, ...row });
  const row = (depth, id, kind) => ({ asset_id: asset, depth, planes: ["energy"], resource: { kind, resource_id: id, revision: "1", state: "current" } });
  return [
    page({ next_page: "pt1.second", relations: [{ ...stationCharger, core_type: "contains", in_plane: true, orientation: "as_core" }], resources: [row(0, station, "resource.charging_station")] }),
    page({
      capabilities: [{ ...published, activation_evidence: [], constraints: [], definition: { id: "evse.capability.read.evse", pack, version: "1.0.0" }, instance_id: "capability:resource:surface:one@fixture", service_instance: service }],
      resources: [row(1, charger, "resource.evse")],
      services: [{ ...published, definition: { id: "evse.service.evse", pack, version: "1.0.0" }, instance_id: service, resource: charger }],
    }),
  ];
};

export const servedTraversal = (entry) => {
  const page = (row) => ({ catalog: digest("catalog"), ...cut(), entry, ...row });
  const row = (depth, id, kind) => ({ asset_id: asset, depth, kind, planes: ["physical", "energy"], resource_id: id });
  return [
    page({ next_page: "pt1.second", relations: [stationCharger], resources: [row(0, station, "resource.charging_station")] }),
    page({ frontier: [{ not_followed: 1, reason: "depth_limit", resource_id: charger }], resources: [row(1, charger, "resource.evse")] }),
  ];
};
