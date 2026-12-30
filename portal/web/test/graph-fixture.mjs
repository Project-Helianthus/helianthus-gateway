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
  const { context, node } = graphHarness("../../static/assets/app.js", { fetch, AbortController, TextEncoder, setTimeout, clearTimeout });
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
const packed = (id) => ({ id, owner: { kind: "pack", pack }, version: "1.0.0" });
const factAttributes = (qualifiers, kind = "quantity", subject = "evse") => ({ Aggregation: "member", Direction: "not_applicable", Qualifiers: qualifiers, SignReference: null,
  Subject: { Dimension: packed(`evse.dimension.${subject}`), Kind: `resource.${subject}`, QualifierDimension: null, Status: "resolved" }, Symbols: null, ValueKind: kind });
const core = (id) => ({ id, owner: { contract: "helianthus.semantic.kernel/v1", kind: "core" }, version: "1.0.0" });
const capabilityEntry = (id, service, operation = null) => element({ ElementKind: "capability", Ref: packed(id),
  Capability: { Service: packed(service), Operation: operation && packed(operation) }, Planes: ["physical", "energy", "control", "diagnostic"] });
const equipment = (id) => ({ id, owner: { kind: "pack", pack: { id: "helianthus.pack.equipment", version: "1.0.0" } }, version: "1.0.0" });
export const servedCatalog = () => ({
  digest: digest("catalog"),
  entries: [
    element({ ElementKind: "relation", Planes: ["physical", "energy"], Ref: feeds, Relation: { BasisClasses: ["configuration"], Cardinality: "one_to_many", CoreType: "contains" } }),
    element({ ElementKind: "relation", Planes: ["provenance"], Ref: core("relation.relays"), Relation: { BasisClasses: ["configuration"], Cardinality: "one_to_many", CoreType: "relays" } }),
    element({ Disposition: "unsupported", ElementKind: "presentation", Planes: null, Presentation: { Target: "projection_vocabulary" }, Reason: "catalog.reason.target_presentation", Ref: core("kernel.item_kind") }),
    element({ ElementKind: "fact", Fact: factAttributes(null), Planes: ["energy"], Ref: packed("evse.ac.total_active_power") }),
    element({ ElementKind: "service", Planes: ["physical", "energy"], Ref: packed("evse.service.evse"), Service: { FactKeyDimension: packed("evse.dimension.evse"), SubjectClasses: null, SubjectKind: "resource.evse" } }),
    element({ ElementKind: "fact", Fact: factAttributes([packed("evse.dimension.measurement_type")], "boolean", "meter"), Planes: ["energy"], Ref: packed("evse.accuracy.measured") }),
    element({ ElementKind: "service", Planes: ["energy", "control", "diagnostic"], Ref: equipment("equipment.service.resource"), Service: { SubjectClasses: ["component", "episode", "equipment", "function"], SubjectKind: "" } }),
    capabilityEntry("evse.capability.read.evse", "evse.service.evse"),
    capabilityEntry("evse.capability.read.connector", "evse.service.connector"),
    capabilityEntry("evse.capability.set_evse_mode", "evse.service.evse", "evse.operation.set_evse_mode"),
    capabilityEntry("evse.capability.set_supply", "evse.service.evse", "evse.operation.set_supply"),
    capabilityEntry("evse.capability.set_target", "evse.service.evse", "evse.operation.set_target"),
    element({ ElementKind: "capability", Ref: equipment("equipment.capability.read.resource"),
      Capability: { Service: equipment("equipment.service.resource"), Operation: null }, Planes: ["provenance"] }),
    ...[
      ["evse.mode_supported", "text", "evse", []],
      ["evse.status.fault", "symbol", "evse", []],
      ["evse.target.days", "symbols", "evse", ["target_schedule"]],
      ["evse.limit.charging_enabled_until", "time", "evse", []],
      ["evse.coordination.curve.records", "records", "vehicle", ["coordination_series"]],
    ].map(([id, kind, subject, qualifiers]) => element({ ElementKind: "fact", Ref: packed(id), Planes: ["energy"],
      Fact: factAttributes(qualifiers.length ? qualifiers.map((dimension) => packed(`evse.dimension.${dimension}`)) : null, kind, subject) })),
  ],
  field_metadata: [],
  lenses: [
    { ID: "lens.energy_flow", MaxDepth: 16, Planes: ["energy"], Question: "Where does energy flow?", Relations: null, RootKinds: ["resource.charging_station"] },
    { ID: "lens.electrical", MaxDepth: 0, Planes: ["energy"], Question: "What is connected?", Relations: [feeds], RootKinds: ["resource.charging_station"] },
    { ID: "lens.equipment_composition", MaxDepth: 8, Planes: ["physical"], Question: "What is part of what?", Relations: null, RootKinds: ["resource.equipment"] },
  ],
  planes: ["physical", "energy", "hydraulic", "control", "diagnostic", "provenance"].map((ID) => ({ Admission: admission, ID, Question: "What exists?" })),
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
const power = "evse.ac.total_active_power";
const powerKey = () => ({ dimensions: [{ id: "evse.dimension.evse", value: { kind: "text", text: charger } }], fact_id: power, pack_id: pack.id, pack_version: pack.version });
const evaluated = { candidate_id: "candidate:power", candidate_revision: "1", effective_availability: "available", freshness: "fresh" };
const evidence = () => [{ access: "public", contract: "fixture.evidence/v1", digest: digest("evidence"), kind: "evidence.synthetic", owner: "fixture.owner", redaction: "none" }];
const time = { clock_id: "clock.utc", uncertainty_ns: "0", unix_nanoseconds: "1000" }, monotonic = { clock_epoch_id: "epoch:clock", nanoseconds: "1000" };
const path = { binding_id: published.binding_id, driver_generation: published.driver_generation, source_epoch_id: published.source_epoch_id };
const powerFact = () => ({
  aggregation: "aggregate", asset_id: asset,
  candidates: [{ ...path, candidate_id: evaluated.candidate_id, evidence: evidence(), key: powerKey(),
    freshness_policy: { fresh_for_ns: "1", max_wall_uncertainty_ns: "0", policy_id: "policy:fixture", retain_for_ns: "2", version: "1.0.0" },
    origin: { binding_id: path.binding_id, evidence: evidence(), kind: "native_observation", origin_id: "origin:fixture", source_epoch_id: path.source_epoch_id, source_id: "source:fixture" },
    quality: { assertion: "observed", availability: "available", freshness: "fresh", promotion: "promoted", qualification: "qualified", reasons: [], validity: "good" }, revision: "1",
    times: { evaluate_monotonic: monotonic, evaluated_at: time, receipt_monotonic: monotonic, received_at: time },
    value: { kind: "quantity", quantity: { number: { coefficient: "0", exponent10: 0 }, unit: "unit.watt" } } }],
  conflicts: [], definition: { id: power, pack, version: "1.0.0" }, direction: "non_negative", evaluation: [evaluated], key: powerKey(), revision: "1", subject: charger,
});

// The admitted portal catalog of one contribution that shows the power of the
// charger in the energy lens.
export const servedContribution = (fact = powerFact()) => {
  const ref = (id) => ({ id, pack, version: "1.0.0" });
  const identity = { driver_id: "fixture.driver", manifest_id: "portal.fixture", manifest_version: "1.0.0", digest: digest("descriptor") };
  const field = { id: "power", group: "summary", label: { default: fact.key.fact_id === power ? "Power" : "Reading" }, order: 0,
    ref: fact.definition, service_ref: ref("evse.service.evse"), capability_ref: ref("evse.capability.read.evse") };
  const view = { id: "summary", group: "summary", label: { default: "Readings" }, renderer: "summary", slot: "lens", lens: "lens.energy_flow", field_ids: [field.id], diagnostic_ids: [], order: 0 };
  return {
    contributions: [identity], actions: [], fields: [],
    descriptors: [{ ...identity, descriptor_version: "helianthus.gateway.portal-descriptor/v1", groups: [{ id: "summary", order: 0 }], fields: [field], views: [view], diagnostics: [] }],
    resources: [{ resource_id: charger, domain: pack.id, service_id: field.service_ref.id, capability_id: field.capability_ref.id, state: "CURRENT",
      contribution_driver_id: identity.driver_id, contribution_manifest_id: identity.manifest_id, contribution_manifest_version: identity.manifest_version,
      source: { asset_id: asset, snapshot_id: digest("snapshot"), revision: digest("cut"), binding_id: path.binding_id, source_epoch: path.source_epoch_id, driver_generation: path.driver_generation,
        snapshot: { facts: [] }, evaluation: { facts: [evaluated] }, projection: { dispositions: [{ kind: "fact", item_id: fact.key.fact_id, outcome: "exact", source_keys: [fact.key], loss: [] }] }, selections: [] } }],
  };
};

// The answer of the catalog endpoint for that catalog, with the members that the
// page demands of a catalog read.
export const servedPortalCatalog = (portal) => {
  const { domain, source } = portal.resources[0], revision = source.revision.slice(7);
  const evaluated = ({ source, ...row }) => ({ ...row, source: { ...source, evaluation_digest: digest("evaluation") } });
  return structuredClone({ ...portal, resources: portal.resources.map(evaluated), actions: portal.actions.map(evaluated),
    contract: "helianthus.gateway.portal-catalog/v1", catalog_revision: revision, catalog_digest: revision, evaluation_instant: "synthetic",
    domains: [{ pack: { id: domain, version: "1.0.0" }, source_state: "PRESENT" }], quarantines: [] });
};

export const servedLens = (lens = "lens.energy_flow") => {
  const page = (row) => ({ catalog: digest("catalog"), contract: "helianthus.semantic.lens-result/v1", cut: cut(), entry: { kind: "lens_roots", lens }, lens, ...row });
  const row = (depth, id, kind) => ({ asset_id: asset, depth, planes: ["energy"], resource: { kind, resource_id: id, revision: "1", state: "current" } });
  return [
    page({ next_page: "pt1.second", relations: [{ ...stationCharger, core_type: "contains", in_plane: true, orientation: "as_core" }], resources: [row(0, station, "resource.charging_station")] }),
    page({
      capabilities: [{ ...published, activation_evidence: [], constraints: [], definition: { id: "evse.capability.read.evse", pack, version: "1.0.0" }, instance_id: "capability:resource:surface:one@fixture", service_instance: service }],
      facts: [powerFact()],
      resources: [row(1, charger, "resource.evse")],
      services: [{ ...published, definition: { id: "evse.service.evse", pack, version: "1.0.0" }, instance_id: service, resource: charger }],
    }),
  ];
};

// A walk from a resource starts at that resource. A walk from the sites starts at
// the station here, because the page does not read the kind of a root.
export const servedTraversal = (entry) => {
  const page = (row) => ({ catalog: digest("catalog"), ...cut(), entry, ...row });
  const row = (depth, id) => ({ asset_id: asset, depth, kind: id === station ? "resource.charging_station" : "resource.evse", planes: ["physical", "energy"], resource_id: id });
  const [root, reached] = entry?.resource === charger ? [charger, station] : [station, charger];
  return [
    page({ next_page: "pt1.second", relations: [stationCharger], resources: [row(0, root)] }),
    page({ frontier: [{ not_followed: 1, reason: "fanout_limit", resource_id: reached }], resources: [row(1, reached)] }),
  ];
};
