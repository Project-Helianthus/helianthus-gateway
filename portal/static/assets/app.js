// Generated from portal/web/src/app.js. DO NOT EDIT.
const THEME_KEY = "helianthus-portal-theme";
const PORTAL_CATALOG_CONTRACT = "helianthus.gateway.portal-catalog/v1";
const PORTAL_CATALOG_MAX_CONTRIBUTIONS = 64;
const PORTAL_CATALOG_MAX_RESOURCES = 64;
const PORTAL_CATALOG_MAX_FIELDS = 128;
const PORTAL_CATALOG_MAX_QUARANTINES = 64;
const PORTAL_CATALOG_MAX_TEXT = 512;
const PORTAL_CATALOG_MAX_NODES = 512;
const PORTAL_SEMANTIC_MAX_NODES = 512;
const PORTAL_SEMANTIC_PAGE_CARDS = 16;
const PORTAL_SEMANTIC_NODE_ERROR = "semantic render node budget exceeded";
const PORTAL_SEMANTIC_MAX_BYTES = 4 * 1024 * 1024;
const PORTAL_CATALOG_MAX_EVIDENCE_PAGE_ROWS = 128;
const PORTAL_CATALOG_MAX_QUALITY_CANDIDATES = 8;
const PORTAL_CATALOG_TIMEOUT_MS = 5000;
function isPlainRecord(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function catalogText(value) {
  let text;
  if (typeof value === "string") {
    text = value;
  } else if (value === null) {
    text = "null";
  } else if (typeof value === "number" || typeof value === "boolean") {
    text = String(value);
  } else {
    try {
      text = JSON.stringify(value);
    } catch {
      text = "unavailable";
    }
  }
  return typeof text === "string" ? text.slice(0, PORTAL_CATALOG_MAX_TEXT) : "unavailable";
}

function hasCatalogStrings(value, names) {
  return isPlainRecord(value) && names.every((name) => typeof value[name] === "string" && value[name].length > 0 && value[name].length <= PORTAL_CATALOG_MAX_TEXT);
}

function hasRequiredCatalogStrings(value, names) {
  return isPlainRecord(value) && names.every((name) => typeof value[name] === "string" && value[name].length > 0);
}

function catalogContributionKey(row) {
  return JSON.stringify([
    row.contribution_driver_id ?? row.driver_id,
    row.contribution_manifest_id ?? row.manifest_id,
    row.contribution_manifest_version ?? row.manifest_version,
  ]);
}

function catalogResourceKey(row) {
  return row?.resource_id;
}

function validCatalogSource(source) {
  return hasCatalogStrings(source, ["asset_id", "snapshot_id", "evaluation_digest"]) &&
    hasRequiredCatalogStrings(source, ["revision", "binding_id", "source_epoch"]) &&
    typeof source.driver_generation === "string" && /^(0|[1-9][0-9]*)$/.test(source.driver_generation) &&
    isPlainRecord(source.snapshot) && isPlainRecord(source.evaluation) &&
    Array.isArray(source.selections) && isPlainRecord(source.projection);
}

function validatePortalCatalog(catalog) {
  if (!hasCatalogStrings(catalog, ["contract", "catalog_revision", "catalog_digest", "evaluation_instant"]) ||
      catalog.contract !== PORTAL_CATALOG_CONTRACT ||
      !/^[a-f0-9]{64}$/.test(catalog.catalog_revision) || !/^[a-f0-9]{64}$/.test(catalog.catalog_digest) ||
      !Array.isArray(catalog.domains) ||
      !Array.isArray(catalog.contributions) ||
      !Array.isArray(catalog.resources) ||
      !Array.isArray(catalog.fields) || catalog.fields.length > PORTAL_CATALOG_MAX_FIELDS ||
      !Array.isArray(catalog.actions) ||
      !Array.isArray(catalog.quarantines) || catalog.quarantines.length > PORTAL_CATALOG_MAX_QUARANTINES) {
    return false;
  }
  const domains = new Set();
  const domainStates = new Map();
  for (const domain of catalog.domains) {
    if (!isPlainRecord(domain) || !hasCatalogStrings(domain.pack, ["id", "version"]) ||
        !/^\d+\.\d+\.\d+$/.test(domain.pack.version) || domains.has(domain.pack.id) ||
        !["PRESENT", "ABSENT"].includes(domain.source_state) ||
        (domain.reason !== undefined && (typeof domain.reason !== "string" || domain.reason.length > PORTAL_CATALOG_MAX_TEXT))) return false;
    domains.add(domain.pack.id);
    domainStates.set(domain.pack.id, domain.source_state);
  }
  const contributionKeys = new Set();
  for (const contribution of catalog.contributions) {
    if (!hasCatalogStrings(contribution, ["driver_id", "manifest_id", "manifest_version", "digest"]) || !/^sha256:[a-f0-9]{64}$/.test(contribution.digest)) return false;
    contributionKeys.add(catalogContributionKey(contribution));
  }
  const resources = new Map();
  for (const resource of catalog.resources) {
    if (!hasCatalogStrings(resource, ["resource_id", "domain", "service_id", "capability_id", "contribution_driver_id", "contribution_manifest_id", "contribution_manifest_version", "state"]) ||
        !domains.has(resource.domain) || domainStates.get(resource.domain) !== "PRESENT" || !validCatalogSource(resource.source) || resources.has(catalogResourceKey(resource)) ||
        !contributionKeys.has(catalogContributionKey(resource))) return false;
    resources.set(catalogResourceKey(resource), resource);
  }
  for (const field of catalog.fields) {
    if (!hasCatalogStrings(field, ["id", "resource_id", "definition_id", "unit_id", "contribution_driver_id", "contribution_manifest_id", "contribution_manifest_version", "quality", "projection"]) ||
        !Object.hasOwn(field, "value") || !contributionKeys.has(catalogContributionKey(field)) || !resources.has(catalogResourceKey(field)) || catalogContributionKey(resources.get(catalogResourceKey(field))) !== catalogContributionKey(field)) return false;
  }
  for (const action of catalog.actions) {
    const resource = resources.get(catalogResourceKey(action ?? {}));
    const route = ["operation_id", "native_member_id"].filter((key) => Object.hasOwn(action ?? {}, key));
    if (route.length !== 1 || !hasCatalogStrings(action, route) || !resource || catalogContributionKey(resource) !== catalogContributionKey(action) ||
        resource.service_id !== action.service_id || resource.capability_id !== action.capability_id) return false;
    if (!hasCatalogStrings(action, ["id", "resource_id", "service_id", "capability_id", "contribution_driver_id", "contribution_manifest_id", "contribution_manifest_version"]) ||
        !contributionKeys.has(catalogContributionKey(action)) || !resources.has(catalogResourceKey(action)) || !validCatalogSource(action.source) ||
        typeof action.discoverable !== "boolean" || typeof action.enabled !== "boolean" ||
        (action.reason !== undefined && (typeof action.reason !== "string" || action.reason.length > PORTAL_CATALOG_MAX_TEXT))) return false;
  }
  return catalog.quarantines.every((row) => hasCatalogStrings(row, ["driver_id", "manifest_id", "manifest_version", "reason"]));
}

function catalogRecordWindow(record, key, max = 8) {
  const entries = Array.isArray(record?.[key]) ? record[key] : [];
  const valid = entries.filter(isPlainRecord);
  return { records: valid.slice(0, max), omitted: entries.length - valid.slice(0, max).length };
}

function catalogValueWindow(record, key, max = 8) {
  const entries = Array.isArray(record?.[key]) ? record[key] : [];
  const valid = entries.filter((value) => typeof value === "string" && value.length > 0);
  return { records: valid.slice(0, max), omitted: entries.length - valid.slice(0, max).length };
}

function catalogFactKey(key) {
  if (!isPlainRecord(key) || ![key.pack_id, key.pack_version, key.fact_id].every((value) => typeof value === "string" && value.length > 0)) return "unavailable";
  return `${catalogBrief(key.pack_id, 48)}@${catalogBrief(key.pack_version, 24)}/${catalogBrief(key.fact_id, 80)}`;
}

function portalFactKeyDimensionSummaries(prefix, key, context = "", identityLabel = "key") {
  const factKey = catalogFactKey(key);
  const identity = `${context ? `${context}; ` : ""}${identityLabel}=${factKey}`;
  const dimensions = catalogRecordWindow(key, "dimensions");
  const rows = [];
  const omitted = catalogOmitted(dimensions.omitted, "dimension(s)");
  if (omitted) rows.push(`${prefix} dimension: ${identity}; ${omitted}`);
  for (const [index, dimension] of dimensions.records.entries()) {
    rows.push(`${prefix} dimension: ${identity}; id=${catalogBrief(dimension.id ?? "unavailable", 80)}; value=${catalogBrief(dimension.value ?? "unavailable", 160)}`);
    rows.push(...portalCandidateValueSummaries(`${identity}; dimension=${index}`, dimension.value).map((row) => row.replace("Quality value", `${prefix} dimension value`)));
  }
  return rows;
}

function portalProjectionSourceKeySummaries(itemID, sourceKey) {
  const factKey = catalogFactKey(sourceKey);
  return [
    `Projection source key: item=${itemID}; source_key=${factKey}`,
    ...portalFactKeyDimensionSummaries("Projection source key", sourceKey, `item=${itemID}`, "source_key"),
  ];
}

function catalogBrief(value, max = 48) {
  const text = catalogText(value);
  return text.length > max ? `${text.slice(0, Math.max(0, max - 1))}…` : text;
}

function catalogOmitted(count, label) {
  return count > 0 ? `+${count} ${label} omitted` : "";
}

function portalWindowSummaries(prefix, window, omittedLabel, values, empty) {
  const omitted = catalogOmitted(window.omitted, omittedLabel);
  if (values.length === 0) return [`${prefix}: ${omitted}${omitted ? "; " : ""}${empty}`];
  return [
    ...(omitted ? [`${prefix}: ${omitted}`] : []),
    ...values.map((value) => `${prefix}: ${value}`),
  ];
}

function portalEvaluationSummaries(evaluation) {
  const facts = catalogRecordWindow(evaluation, "facts");
  const values = facts.records.map((fact) => `candidate_id=${catalogBrief(fact.candidate_id ?? "unavailable", 80)}; candidate_revision=${catalogBrief(fact.candidate_revision ?? "unavailable", 48)}; freshness=${catalogBrief(fact.freshness ?? "unavailable", 80)}; availability=${catalogBrief(fact.effective_availability ?? "unavailable", 80)}`);
  const context = isPlainRecord(evaluation?.context) ? evaluation.context : {};
  const evaluatedAt = context.evaluated_at === undefined ? "unavailable" : catalogBrief(context.evaluated_at, 400);
  return [
    ...portalWindowSummaries("Evaluation", facts, "fact(s)", values, "unavailable"),
    `Evaluation context: evaluated_at=${evaluatedAt}`,
  ];
}

function portalCandidateValueSummaries(candidateID, value) {
  const prefix = `Quality value: candidate=${catalogBrief(candidateID, 80)}`;
  if (!isPlainRecord(value)) return [`${prefix}; unavailable`];
  const kind = catalogBrief(value.kind ?? "unavailable", 48);
  if (value.kind === "quantity") {
    const quantity = isPlainRecord(value.quantity) ? value.quantity : {};
    const number = isPlainRecord(quantity.number) ? quantity.number : {};
    return [`${prefix}; kind=quantity; coefficient=${catalogBrief(number.coefficient ?? "unavailable", 96)}; exponent10=${catalogBrief(number.exponent10 ?? "unavailable", 48)}; unit=${catalogBrief(quantity.unit ?? "unavailable", 96)}`];
  }
  if (value.kind === "boolean") return [`${prefix}; kind=boolean; boolean=${Object.hasOwn(value, "boolean") ? catalogBrief(value.boolean, 48) : "unavailable"}`];
  if (value.kind === "text") return [`${prefix}; kind=text; text=${Object.hasOwn(value, "text") ? catalogBrief(value.text, 240) : "unavailable"}`];
  if (value.kind === "symbol") {
    const symbol = isPlainRecord(value.symbol) ? value.symbol : {};
    return [`${prefix}; kind=symbol; namespace=${catalogBrief(symbol.namespace ?? "unavailable", 96)}; token=${catalogBrief(symbol.token ?? "unavailable", 160)}; known=${catalogBrief(symbol.known ?? "unavailable", 48)}`];
  }
  if (value.kind === "symbols") {
    const symbols = catalogRecordWindow(value, "symbols");
    const omitted = catalogOmitted(symbols.omitted, "symbol(s)");
    const rows = [`${prefix}; kind=symbols; symbols=${symbols.records.length}${omitted ? `; ${omitted}` : ""}`];
    for (const symbol of symbols.records) rows.push(`Quality value symbol: candidate=${catalogBrief(candidateID, 80)}; namespace=${catalogBrief(symbol.namespace ?? "unavailable", 96)}; token=${catalogBrief(symbol.token ?? "unavailable", 160)}; known=${catalogBrief(symbol.known ?? "unavailable", 48)}`);
    return rows;
  }
  if (value.kind === "time") return [`${prefix}; kind=time; time=${catalogBrief(value.time ?? "unavailable", 240)}`];
  return [`${prefix}; kind=${kind}; representation=${catalogBrief(value, 240)}`];
}

function portalCandidateEvidenceSummaries(prefix, candidateID, record) {
  const evidence = catalogRecordWindow(record, "evidence");
  const candidate = catalogBrief(candidateID, 80);
  const omitted = catalogOmitted(evidence.omitted, "evidence ref(s)");
  if (evidence.records.length === 0) return [`${prefix}: candidate=${candidate}; ${omitted}${omitted ? "; " : ""}none`];
  const rows = [...(omitted ? [`${prefix}: candidate=${candidate}; ${omitted}`] : [])];
  for (const [index, entry] of evidence.records.entries()) {
    const ref = `${prefix}: candidate=${candidate}; ref=${index}`;
    rows.push(
      `${ref}; owner=${catalogBrief(entry.owner ?? "unavailable", 96)}`,
      `${ref}; kind=${catalogBrief(entry.kind ?? "unavailable", 96)}`,
      `${ref}; digest=${catalogBrief(entry.digest ?? "unavailable", 160)}`,
      `${ref}; contract=${catalogBrief(entry.contract ?? "unavailable", 96)}`,
      `${ref}; access=${catalogBrief(entry.access ?? "unavailable", 48)}`,
      `${ref}; redaction=${catalogBrief(entry.redaction ?? "unavailable", 48)}`,
    );
  }
  return rows;
}

function portalCandidateReasonSummaries(candidateID, quality) {
  const reasons = catalogValueWindow(quality, "reasons");
  const candidate = catalogBrief(candidateID, 80);
  const omitted = catalogOmitted(reasons.omitted, "reason(s)");
  if (reasons.records.length === 0) return omitted ? [`Quality reason: candidate=${candidate}; ${omitted}`] : [];
  return [
    ...(omitted ? [`Quality reason: candidate=${candidate}; ${omitted}`] : []),
    ...reasons.records.map((reason) => `Quality reason: candidate=${candidate}; reason=${catalogBrief(reason, 160)}`),
  ];
}

function portalCandidateProvenanceSummaries(candidate, candidateID) {
  const origin = isPlainRecord(candidate.origin) ? candidate.origin : {};
  const candidateText = catalogBrief(candidateID, 80);
  return [
    ...["binding_id", "source_epoch_id", "driver_generation"].map((name) => `Quality provenance: candidate=${candidateText}; ${name}=${catalogBrief(candidate[name] ?? "unavailable", 160)}`),
    `Quality provenance: candidate=${candidateText}; origin_source_id=${catalogBrief(origin.source_id ?? "unavailable", 160)}`,
    ...["origin_id", "kind", "source_epoch_id", "binding_id"].map((name) => `Quality origin: candidate=${candidateText}; ${name}=${catalogBrief(origin[name] ?? "unavailable", 160)}`),
    ...portalCandidateEvidenceSummaries("Quality origin evidence", candidateID, origin),
    ...portalCandidateEvidenceSummaries("Quality evidence", candidateID, candidate),
  ];
}

function portalCandidateTimePointSummaries(candidateID, coordinate, point, label = "Quality time") {
  const prefix = `${label}: candidate=${catalogBrief(candidateID, 80)}; coordinate=${coordinate}`;
  if (!isPlainRecord(point)) return [`${prefix}; unavailable`];
  return [
    `${prefix}.unix_nanoseconds; value=${catalogBrief(point.unix_nanoseconds ?? "unavailable", 160)}`,
    `${prefix}.clock_id; value=${catalogBrief(point.clock_id ?? "unavailable", 160)}`,
    `${prefix}.uncertainty_ns; value=${catalogBrief(point.uncertainty_ns ?? "unavailable", 96)}`,
  ];
}

function portalCandidateMonotonicSummaries(candidateID, coordinate, point) {
  const prefix = `Quality monotonic: candidate=${catalogBrief(candidateID, 80)}; coordinate=${coordinate}`;
  if (!isPlainRecord(point)) return [`${prefix}; unavailable`];
  return [
    `${prefix}.clock_epoch_id; value=${catalogBrief(point.clock_epoch_id ?? "unavailable", 160)}`,
    `${prefix}.nanoseconds; value=${catalogBrief(point.nanoseconds ?? "unavailable", 160)}`,
  ];
}

function portalCandidateTimingSummaries(candidate, candidateID) {
  if (!isPlainRecord(candidate.times)) return [`Quality times: candidate=${catalogBrief(candidateID, 80)}; unavailable`];
  return [
    ...portalCandidateTimePointSummaries(candidateID, "phenomenon_at", candidate.times.phenomenon_at),
    ...portalCandidateTimePointSummaries(candidateID, "source_at", candidate.times.source_at),
    ...portalCandidateTimePointSummaries(candidateID, "received_at", candidate.times.received_at),
    ...portalCandidateMonotonicSummaries(candidateID, "receipt_monotonic", candidate.times.receipt_monotonic),
    ...portalCandidateTimePointSummaries(candidateID, "evaluated_at", candidate.times.evaluated_at),
    ...portalCandidateMonotonicSummaries(candidateID, "evaluate_monotonic", candidate.times.evaluate_monotonic),
  ];
}

function portalCandidateFreshnessPolicySummaries(candidate, candidateID) {
  const prefix = `Quality freshness policy: candidate=${catalogBrief(candidateID, 80)}`;
  if (!isPlainRecord(candidate.freshness_policy)) return [`${prefix}; unavailable`];
  const policy = candidate.freshness_policy;
  return [
    `${prefix}; policy_id=${catalogBrief(policy.policy_id ?? "unavailable", 160)}`,
    `${prefix}; version=${catalogBrief(policy.version ?? "unavailable", 96)}`,
    `${prefix}; fresh_for_ns=${catalogBrief(policy.fresh_for_ns ?? "unavailable", 160)}`,
    `${prefix}; retain_for_ns=${catalogBrief(policy.retain_for_ns ?? "unavailable", 160)}`,
    `${prefix}; max_wall_uncertainty_ns=${catalogBrief(policy.max_wall_uncertainty_ns ?? "unavailable", 160)}`,
  ];
}

function portalCandidateCausalSummaries(candidate, candidateID) {
  if (!isPlainRecord(candidate.causal)) return [];
  const causal = candidate.causal;
  const candidateText = catalogBrief(candidateID, 80);
  const origin = isPlainRecord(causal.origin) ? causal.origin : {};
  const paths = catalogValueWindow(causal, "path");
  const omitted = catalogOmitted(paths.omitted, "target(s)");
  const rows = [
    `Causal origin: candidate=${candidateText}; origin_id=${catalogBrief(origin.origin_id ?? "unavailable", 96)}`,
    `Causal origin: candidate=${candidateText}; kind=${catalogBrief(origin.kind ?? "unavailable", 64)}`,
    `Causal origin: candidate=${candidateText}; source_id=${catalogBrief(origin.source_id ?? "unavailable", 96)}`,
    `Causal origin: candidate=${candidateText}; source_epoch_id=${catalogBrief(origin.source_epoch_id ?? "unavailable", 96)}`,
    `Causal origin: candidate=${candidateText}; binding_id=${catalogBrief(origin.binding_id ?? "unavailable", 96)}`,
    ...portalCandidateEvidenceSummaries("Causal origin evidence", candidateID, origin),
    `Causal correlation: candidate=${candidateText}; correlation_id=${catalogBrief(causal.correlation_id ?? "unavailable", 160)}`,
    `Causal correlation: candidate=${candidateText}; parent_correlation_id=${catalogBrief(causal.parent_correlation_id ?? "unavailable", 160)}`,
    `Causal hops: candidate=${candidateText}; hop_count=${catalogBrief(causal.hop_count ?? "unavailable", 48)}`,
    `Causal hops: candidate=${candidateText}; max_hops=${catalogBrief(causal.max_hops ?? "unavailable", 48)}`,
    ...portalCandidateTimePointSummaries(candidateID, "causal.first_seen_at", causal.first_seen_at, "Causal time"),
    ...portalCandidateTimePointSummaries(candidateID, "causal.expires_at", causal.expires_at, "Causal time"),
    ...(omitted ? [`Causal path: candidate=${candidateText}; ${omitted}`] : []),
    ...paths.records.map((target, index) => `Causal path: candidate=${candidateText}; path=${index}; target_id=${catalogBrief(target, 160)}`),
  ];
  return rows;
}

function portalCandidateDerivationSummaries(candidate, candidateID) {
  if (!isPlainRecord(candidate.derivation)) return [];
  const derivation = candidate.derivation;
  const candidateText = catalogBrief(candidateID, 80);
  const inputs = catalogRecordWindow(derivation, "inputs");
  const rows = [
    `Derivation: candidate=${candidateText}; algorithm=${catalogBrief(derivation.algorithm ?? "unavailable", 160)}`,
    `Derivation: candidate=${candidateText}; version=${catalogBrief(derivation.version ?? "unavailable", 96)}`,
  ];
  const omittedInputs = catalogOmitted(inputs.omitted, "input(s)");
  if (omittedInputs) rows.push(`Derivation input: candidate=${candidateText}; ${omittedInputs}`);
  for (const [inputIndex, input] of inputs.records.entries()) {
    const prefix = `Derivation input: candidate=${candidateText}; input=${inputIndex}`;
    rows.push(
      `${prefix}; candidate_id=${catalogBrief(input.candidate_id ?? "unavailable", 80)}`,
      `${prefix}; candidate_revision=${catalogBrief(input.candidate_revision ?? "unavailable", 96)}`,
    );
    const paths = catalogRecordWindow(input, "source_paths");
    const omittedPaths = catalogOmitted(paths.omitted, "source path(s)");
    if (omittedPaths) rows.push(`Derivation source path: candidate=${candidateText}; input=${inputIndex}; ${omittedPaths}`);
    for (const [pathIndex, path] of paths.records.entries()) {
      const pathPrefix = `Derivation source path: candidate=${candidateText}; input=${inputIndex}; path=${pathIndex}`;
      rows.push(
        `${pathPrefix}; binding_id=${catalogBrief(path.binding_id ?? "unavailable", 96)}`,
        `${pathPrefix}; source_id=${catalogBrief(path.source_id ?? "unavailable", 96)}`,
        `${pathPrefix}; source_epoch_id=${catalogBrief(path.source_epoch_id ?? "unavailable", 96)}`,
        `${pathPrefix}; driver_generation=${catalogBrief(path.driver_generation ?? "unavailable", 96)}`,
      );
    }
  }
  rows.push(...portalCandidateEvidenceSummaries("Derivation evidence", candidateID, derivation));
  return rows;
}

function portalQualitySummaries(snapshot) {
  const facts = catalogRecordWindow(snapshot, "facts");
  const values = [];
  let omittedCandidates = 0;
  for (const [factIndex, fact] of facts.records.entries()) {
    const factKey = isPlainRecord(fact.key) ? fact.key : {};
    values.push(`Fact envelope: index=${factIndex}; asset_id=${catalogBrief(fact.asset_id ?? "unavailable", 160)}`);
    values.push(`Fact envelope: index=${factIndex}; key=${catalogFactKey(factKey)}`);
    values.push(`Fact envelope: index=${factIndex}; revision=${catalogBrief(fact.revision ?? "unavailable", 96)}`);
    values.push(...portalFactKeyDimensionSummaries("Fact envelope key", factKey, `index=${factIndex}`));
    const candidates = Array.isArray(fact.candidates) ? fact.candidates : [];
    for (const candidate of candidates) {
      if (!isPlainRecord(candidate) || values.filter((value) => value.startsWith("Quality: candidate=")).length >= PORTAL_CATALOG_MAX_QUALITY_CANDIDATES) {
        omittedCandidates += 1;
        continue;
      }
      const candidateID = candidate.candidate_id ?? "unavailable";
      const quality = isPlainRecord(candidate.quality) ? candidate.quality : {};
      const key = isPlainRecord(candidate.key) ? candidate.key : {};
      values.push(`Quality: candidate=${catalogBrief(candidateID, 80)}; assertion=${catalogBrief(quality.assertion ?? "unavailable", 48)}; qualification=${catalogBrief(quality.qualification ?? "unavailable", 48)}; promotion=${catalogBrief(quality.promotion ?? "unavailable", 48)}; validity=${catalogBrief(quality.validity ?? "unavailable", 48)}; availability=${catalogBrief(quality.availability ?? "unavailable", 48)}; freshness=${catalogBrief(quality.freshness ?? "unavailable", 48)}`);
      values.push(...portalCandidateReasonSummaries(candidateID, quality));
      values.push(`Quality key: candidate=${catalogBrief(candidateID, 80)}; key=${catalogFactKey(key)}`);
      values.push(...portalFactKeyDimensionSummaries("Quality key", key, `candidate=${catalogBrief(candidateID, 80)}`));
      values.push(...portalCandidateValueSummaries(candidateID, candidate.value));
      values.push(...portalCandidateProvenanceSummaries(candidate, candidateID));
      values.push(...portalCandidateTimingSummaries(candidate, candidateID));
      values.push(...portalCandidateFreshnessPolicySummaries(candidate, candidateID));
      values.push(`Candidate revision: candidate=${catalogBrief(candidateID, 80)}; revision=${catalogBrief(candidate.revision ?? "unavailable", 96)}`);
      values.push(...portalCandidateCausalSummaries(candidate, candidateID));
      values.push(...portalCandidateDerivationSummaries(candidate, candidateID));
    }
  }
  const omitted = [catalogOmitted(facts.omitted, "fact(s)"), catalogOmitted(omittedCandidates, "candidate(s)")].filter(Boolean).join("; ");
  if (values.length === 0) return [`Quality: ${omitted}${omitted ? "; " : ""}unavailable`];
  return [
    ...(omitted ? [`Quality: ${omitted}`] : []),
    ...values,
  ];
}

function portalCatalogMetadataSummaries(catalog) {
  return [
    `Catalog revision: ${catalogBrief(catalog.catalog_revision, 96)}`,
    `Catalog digest: ${catalogBrief(catalog.catalog_digest, 96)}`,
    `Catalog evaluation instant: ${catalogBrief(catalog.evaluation_instant, 240)}`,
  ];
}

// Every instance has a contribution of its own, so the admitted number has no
// limit; the page lists a window of them.
function portalContributionWindow(catalog) {
  return catalogRecordWindow(catalog, "contributions", PORTAL_CATALOG_MAX_CONTRIBUTIONS);
}

function portalContributionSummaries(contribution) {
  const identity = `${catalogBrief(contribution.driver_id, 96)}/${catalogBrief(contribution.manifest_id, 96)}@${catalogBrief(contribution.manifest_version, 48)}`;
  return [
    `Contribution: ${identity}`,
    `Contribution digest: ${identity}; digest=${catalogBrief(contribution.digest, 96)}`,
  ];
}

function portalLifecycleSummaries(snapshot) {
  const sources = catalogRecordWindow(snapshot, "sources");
  const bindings = catalogRecordWindow(snapshot, "bindings");
  const fences = catalogRecordWindow(snapshot, "fences");
  const cursors = catalogRecordWindow(snapshot, "cursors");
  const rows = [
    ...portalWindowSummaries("Provenance source", sources, "source(s)", sources.records.map((source) => `${catalogBrief(source.source_id ?? "source", 80)}@${catalogBrief(source.source_epoch_id ?? "epoch", 80)}; state=${catalogBrief(source.state ?? "unavailable", 80)}`), "unavailable"),
    ...portalWindowSummaries("Provenance binding", bindings, "binding(s)", bindings.records.map((binding) => `${catalogBrief(binding.binding_id ?? "binding", 80)}@${catalogBrief(binding.source_epoch_id ?? "epoch", 80)}; generation=${catalogBrief(binding.driver_generation ?? "unavailable", 48)}; state=${catalogBrief(binding.state ?? "unavailable", 80)}`), "unavailable"),
    ...portalWindowSummaries("Lifecycle fence", fences, "fence(s)", fences.records.map((fence) => `${catalogBrief(fence.source_id ?? "source", 80)}@${catalogBrief(fence.source_epoch_id ?? "epoch", 80)}; generation=${catalogBrief(fence.driver_generation ?? "unavailable", 48)}; reason=${catalogBrief(fence.reason ?? "unavailable", 96)}`), "none"),
    ...portalWindowSummaries("Lifecycle cursor", cursors, "cursor(s)", cursors.records.map((cursor) => `${catalogBrief(cursor.source_id ?? "source", 80)}@${catalogBrief(cursor.source_epoch_id ?? "epoch", 80)}; generation=${catalogBrief(cursor.driver_generation ?? "unavailable", 48)}; fenced=${catalogBrief(cursor.fenced ?? "unavailable", 48)}`), "unavailable"),
  ];
  for (const [index, source] of sources.records.entries()) {
    const prefix = `Lifecycle source: index=${index}`;
    for (const name of ["source_id", "source_epoch_id", "protocol_id", "profile_id", "profile_version", "state", "revision"]) rows.push(`${prefix}; ${name}=${catalogBrief(source[name] ?? "unavailable", 160)}`);
    rows.push(...portalRecordEvidenceSummaries("Lifecycle source registry", `index=${index}`, { evidence: [source.registry_evidence].filter(isPlainRecord) }));
    rows.push(...portalCandidateTimePointSummaries(`source-${index}`, "started_at", source.started_at, "Lifecycle source time").map((row) => row.replace("candidate=source-", "index=")));
  }
  for (const [index, binding] of bindings.records.entries()) {
    const prefix = `Lifecycle binding: index=${index}`;
    for (const name of ["binding_id", "asset_id", "source_id", "source_epoch_id", "driver_generation", "state", "revision"]) rows.push(`${prefix}; ${name}=${catalogBrief(binding[name] ?? "unavailable", 160)}`);
    rows.push(...portalRecordEvidenceSummaries("Lifecycle binding native resource", `index=${index}`, { evidence: [binding.native_resource].filter(isPlainRecord) }));
  }
  for (const [index, fence] of fences.records.entries()) {
    const prefix = `Lifecycle fence detail: index=${index}`;
    for (const name of ["source_id", "source_epoch_id", "driver_generation", "reason", "revision"]) rows.push(`${prefix}; ${name}=${catalogBrief(fence[name] ?? "unavailable", 160)}`);
    rows.push(...portalRecordEvidenceSummaries("Lifecycle fence evidence", `index=${index}`, fence));
  }
  for (const [index, cursor] of cursors.records.entries()) {
    const prefix = `Lifecycle cursor detail: index=${index}`;
    for (const name of ["source_id", "source_epoch_id", "driver_generation", "last_sequence", "last_batch_digest", "fenced"]) rows.push(`${prefix}; ${name}=${catalogBrief(cursor[name] ?? "unavailable", 160)}`);
  }
  return rows;
}

function portalProjectionSummaries(projection) {
  const dispositions = catalogRecordWindow(projection, "dispositions");
  const record = isPlainRecord(projection) ? projection : {};
  const rows = [
    `Projection header: contract=${catalogBrief(record.contract ?? "unavailable", 160)}`,
    `Projection header: snapshot_id=${catalogBrief(record.snapshot_id ?? "unavailable", 160)}`,
    ...portalRevisionSummaries("Projection revision", record.revisions),
  ];
  const manifest = isPlainRecord(record.manifest) ? record.manifest : {};
  for (const name of ["target_id", "target_version", "kernel_version", "mapping_revision"]) rows.push(`Projection manifest: ${name}=${catalogBrief(manifest[name] ?? "unavailable", 160)}`);
  const packs = catalogRecordWindow(manifest, "pack_versions");
  if (packs.omitted) rows.push(`Projection manifest pack: ${catalogOmitted(packs.omitted, "pack version(s)")}`);
  for (const [index, pack] of packs.records.entries()) rows.push(`Projection manifest pack: index=${index}; id=${catalogBrief(pack.id ?? "unavailable", 96)}; version=${catalogBrief(pack.version ?? "unavailable", 96)}`);
  const requested = catalogRecordWindow(record, "requested");
  if (requested.omitted) rows.push(`Projection requested item: ${catalogOmitted(requested.omitted, "item(s)")}`);
  for (const [index, item] of requested.records.entries()) rows.push(`Projection requested item: index=${index}; item_id=${catalogBrief(item.item_id ?? "unavailable", 160)}; kind=${catalogBrief(item.kind ?? "unavailable", 96)}`);
  if (isPlainRecord(record.causal)) rows.push(...portalCandidateCausalSummaries({ causal: record.causal }, "projection"));
  const omittedDispositions = catalogOmitted(dispositions.omitted, "disposition(s)");
  if (omittedDispositions) rows.push(`Projection: ${omittedDispositions}`);
  if (dispositions.records.length === 0) rows.push("Projection: unavailable");
  for (const disposition of dispositions.records) {
    const itemID = catalogBrief(disposition.item_id ?? "item", 96);
    const sourceKeys = catalogRecordWindow(disposition, "source_keys");
    const omittedSourceKeys = catalogOmitted(sourceKeys.omitted, "source key(s)");
    rows.push(`Projection: item=${itemID}; kind=${catalogBrief(disposition.kind ?? "unavailable", 80)}; outcome=${catalogBrief(disposition.outcome ?? "unavailable", 80)}; reason=${catalogBrief(disposition.reason ?? "unavailable", 96)}; source_keys=${sourceKeys.records.length}${omittedSourceKeys ? `; ${omittedSourceKeys}` : ""}`);
    for (const sourceKey of sourceKeys.records) rows.push(...portalProjectionSourceKeySummaries(itemID, sourceKey));
    const loss = catalogRecordWindow(disposition, "loss");
    const omittedLoss = catalogOmitted(loss.omitted, "loss item(s)");
    if (omittedLoss) rows.push(`Projection loss: item=${itemID}; ${omittedLoss}`);
    if (loss.records.length === 0) {
      rows.push(`Projection loss: item=${itemID}; none`);
      continue;
    }
    for (const entry of loss.records) {
      const kind = catalogBrief(entry.kind ?? "unavailable", 96);
      const sourceItems = catalogValueWindow(entry, "source_items");
      const omittedSourceItems = catalogOmitted(sourceItems.omitted, "source item(s)");
      rows.push(`Projection loss: item=${itemID}; kind=${kind}; description=${catalogBrief(entry.description ?? "unavailable", 160)}; source_items=${sourceItems.records.length}${omittedSourceItems ? `; ${omittedSourceItems}` : ""}`);
      rows.push(`Projection loss reversible: item=${itemID}; kind=${kind}; reversible=${catalogBrief(entry.reversible ?? "unavailable", 48)}`);
      for (const sourceItem of sourceItems.records) rows.push(`Projection loss source: item=${itemID}; kind=${kind}; source_item=${catalogBrief(sourceItem, 160)}`);
    }
  }
  return rows;
}

function portalSelectionContextSummaries(selection, selectedCandidate) {
  const candidate = catalogBrief(selectedCandidate, 80);
  const context = isPlainRecord(selection.context) ? selection.context : {};
  const evaluatedAt = isPlainRecord(context.evaluated_at) ? context.evaluated_at : {};
  const monotonic = isPlainRecord(context.evaluate_monotonic) ? context.evaluate_monotonic : {};
  return [
    `Selection context evaluated_at: selected_candidate=${candidate}; unix_nanoseconds=${catalogBrief(evaluatedAt.unix_nanoseconds ?? "unavailable", 96)}; clock_id=${catalogBrief(evaluatedAt.clock_id ?? "unavailable", 96)}; uncertainty_ns=${catalogBrief(evaluatedAt.uncertainty_ns ?? "unavailable", 48)}`,
    `Selection context evaluate_monotonic: selected_candidate=${candidate}; clock_epoch_id=${catalogBrief(monotonic.clock_epoch_id ?? "unavailable", 96)}; nanoseconds=${catalogBrief(monotonic.nanoseconds ?? "unavailable", 96)}`,
  ];
}

function portalSelectionSummaries(selections) {
  const selected = catalogRecordWindow({ selections }, "selections");
  const values = [];
  for (const selection of selected.records) {
    const key = isPlainRecord(selection.key) ? selection.key : {};
    const factKey = catalogFactKey(key);
    const selectedCandidate = selection.selected_candidate ?? "unavailable";
    const candidate = catalogBrief(selectedCandidate, 80);
    const revisions = isPlainRecord(selection.revisions) ? selection.revisions : {};
    values.push(`Selection: key=${factKey}; selected_candidate=${candidate}; candidate_revision=${catalogBrief(selection.candidate_revision ?? "unavailable", 48)}; policy=${catalogBrief(selection.policy_id ?? "unavailable", 64)}@${catalogBrief(selection.policy_version ?? "unavailable", 32)}`);
    values.push(
      `Selection contract: selected_candidate=${candidate}; contract=${catalogBrief(selection.contract ?? "unavailable", 96)}`,
      `Selection snapshot: selected_candidate=${candidate}; snapshot_id=${catalogBrief(selection.snapshot_id ?? "unavailable", 160)}`,
      `Selection evaluation: selected_candidate=${candidate}; evaluation_digest=${catalogBrief(selection.evaluation_digest ?? "unavailable", 160)}`,
      `Selection presentation: selected_candidate=${candidate}; presentation_only=${catalogBrief(selection.presentation_only ?? "unavailable", 48)}`,
    );
    for (const revision of ["semantic", "identity", "facts", "services", "capabilities"]) values.push(`Selection revision: selected_candidate=${candidate}; ${revision}=${catalogBrief(revisions[revision] ?? "unavailable", 48)}`);
    values.push(...portalSelectionContextSummaries(selection, selectedCandidate));
    values.push(...portalFactKeyDimensionSummaries("Selection key", key, `selected_candidate=${candidate}`));
  }
  const omitted = catalogOmitted(selected.omitted, "selection(s)");
  if (values.length === 0) return [`Selections: ${omitted}${omitted ? "; " : ""}unavailable`];
  return [
    ...(omitted ? [`Selections: ${omitted}`] : []),
    ...values,
  ];
}

function portalConflictSummaries(snapshot) {
  const facts = catalogRecordWindow(snapshot, "facts");
  const values = [];
  let omittedConflicts = 0;
  for (const [factIndex, fact] of facts.records.entries()) {
    const conflicts = catalogRecordWindow(fact, "conflicts");
    omittedConflicts += conflicts.omitted;
    for (const [conflictIndex, conflict] of conflicts.records.entries()) {
      const context = `fact=${factIndex}; conflict=${conflictIndex}`;
      values.push(`conflict=${catalogBrief(conflict.conflict_id ?? "unavailable", 80)}; kind=${catalogBrief(conflict.kind ?? "unavailable", 64)}; state=${catalogBrief(conflict.state ?? "unavailable", 64)}`);
      const candidates = catalogValueWindow(conflict, "candidates");
      if (candidates.omitted) values.push(`Conflict candidate: ${context}; ${catalogOmitted(candidates.omitted, "candidate(s)")}`);
      for (const [index, candidate] of candidates.records.entries()) values.push(`Conflict candidate: ${context}; index=${index}; candidate_id=${catalogBrief(candidate, 96)}`);
      values.push(...portalRecordEvidenceSummaries("Conflict evidence", context, conflict));
    }
  }
  const omitted = [catalogOmitted(facts.omitted, "fact(s)"), catalogOmitted(omittedConflicts, "conflict(s)")].filter(Boolean).join("; ");
  if (values.length === 0) return [`Conflicts: ${omitted}${omitted ? "; " : ""}none`];
  return [
    ...(omitted ? [`Conflicts: ${omitted}`] : []),
    ...values.map((value) => `Conflict: ${value}`),
  ];
}

function portalRetainedCandidateSummaries(prefix, candidate) {
  const record = isPlainRecord(candidate) ? candidate : {};
  const id = record.candidate_id ?? "unavailable";
  const quality = isPlainRecord(record.quality) ? record.quality : {};
  const key = isPlainRecord(record.key) ? record.key : {};
  return [
    `${prefix} candidate: candidate_id=${catalogBrief(id, 80)}`,
    `${prefix} candidate: quality.assertion=${catalogBrief(quality.assertion ?? "unavailable", 64)}`,
    `${prefix} candidate: quality.qualification=${catalogBrief(quality.qualification ?? "unavailable", 64)}`,
    `${prefix} candidate: quality.promotion=${catalogBrief(quality.promotion ?? "unavailable", 64)}`,
    `${prefix} candidate: quality.validity=${catalogBrief(quality.validity ?? "unavailable", 64)}`,
    `${prefix} candidate: quality.availability=${catalogBrief(quality.availability ?? "unavailable", 64)}`,
    `${prefix} candidate: quality.freshness=${catalogBrief(quality.freshness ?? "unavailable", 64)}`,
    ...portalCandidateReasonSummaries(id, quality).map((row) => row.replace(/^Quality/, prefix)),
    `${prefix} key: candidate=${catalogBrief(id, 80)}; key=${catalogFactKey(key)}`,
    ...portalFactKeyDimensionSummaries(`${prefix} key`, key, `candidate=${catalogBrief(id, 80)}`),
    ...portalCandidateValueSummaries(id, record.value).map((row) => row.replace("Quality value", `${prefix} value`)),
    ...portalCandidateProvenanceSummaries(record, id).map((row) => row.replace(/^Quality/, prefix)),
    ...portalCandidateTimingSummaries(record, id).map((row) => row.replace(/^Quality/, prefix)),
    ...portalCandidateFreshnessPolicySummaries(record, id).map((row) => row.replace(/^Quality/, prefix)),
    `${prefix} candidate: revision=${catalogBrief(record.revision ?? "unavailable", 96)}`,
    ...portalCandidateCausalSummaries(record, id).map((row) => row.replace(/^Causal/, `${prefix} causal`)),
    ...portalCandidateDerivationSummaries(record, id).map((row) => row.replace(/^Derivation/, `${prefix} derivation`)),
  ];
}

function portalRetainedSummaries(snapshot) {
  const retained = catalogRecordWindow(snapshot, "retained_observations");
  const values = retained.records.flatMap((entry, index) => {
    const candidate = isPlainRecord(entry.observation) && isPlainRecord(entry.observation.candidate)
      ? entry.observation.candidate
      : isPlainRecord(entry.candidate) ? entry.candidate : {};
    return [`candidate=${catalogBrief(candidate.candidate_id ?? "unavailable", 80)}; removal=${catalogBrief(entry.removal ?? "unavailable", 64)}`, `index=${index}; contract=${catalogBrief(entry.contract ?? "unavailable", 160)}; candidate=${catalogBrief(candidate.candidate_id ?? "unavailable", 80)}; removal=${catalogBrief(entry.removal ?? "unavailable", 64)}`, ...portalRetainedCandidateSummaries(`Retained snapshot index=${index}`, candidate)];
  });
  return portalWindowSummaries("Retained observation", retained, "observation(s)", values, "none");
}

function portalEvaluationRetainedSummaries(evaluation) {
  const retained = catalogRecordWindow(evaluation, "retained_observations");
  const values = retained.records.flatMap((entry, index) => {
    const observation = isPlainRecord(entry.observation) ? entry.observation : {};
    const candidate = isPlainRecord(observation.candidate) ? observation.candidate : {};
    return [`candidate=${catalogBrief(candidate.candidate_id ?? "unavailable", 80)}; removal=${catalogBrief(observation.removal ?? "unavailable", 64)}; freshness=${catalogBrief(entry.freshness ?? "unavailable", 64)}`, `index=${index}; contract=${catalogBrief(observation.contract ?? "unavailable", 160)}; candidate=${catalogBrief(candidate.candidate_id ?? "unavailable", 80)}; removal=${catalogBrief(observation.removal ?? "unavailable", 64)}; freshness=${catalogBrief(entry.freshness ?? "unavailable", 64)}`, ...portalRetainedCandidateSummaries(`Retained evaluation index=${index}`, candidate)];
  });
  return portalWindowSummaries("Retained evaluation", retained, "observation(s)", values, "none");
}

function portalRevisionSummaries(prefix, revisions) {
  const vector = isPlainRecord(revisions) ? revisions : {};
  return ["semantic", "identity", "facts", "services", "capabilities"].map((name) => `${prefix}: ${name}=${catalogBrief(vector[name] ?? "unavailable", 96)}`);
}

function portalRecordEvidenceSummaries(prefix, context, record) {
  const evidence = catalogRecordWindow(record, "evidence");
  const omitted = catalogOmitted(evidence.omitted, "evidence ref(s)");
  const rows = omitted ? [`${prefix}: ${context}; ${omitted}`] : [];
  for (const [index, entry] of evidence.records.entries()) {
    const item = `${prefix}: ${context}; ref=${index}`;
    for (const name of ["owner", "kind", "digest", "contract", "access", "redaction"]) rows.push(`${item}; ${name}=${catalogBrief(entry[name] ?? "unavailable", 160)}`);
  }
  return rows;
}

function portalSnapshotHeaderSummaries(snapshot) {
  const record = isPlainRecord(snapshot) ? snapshot : {};
  const rows = [
    `Snapshot header: contract=${catalogBrief(record.contract ?? "unavailable", 160)}`,
    `Snapshot header: snapshot_id=${catalogBrief(record.snapshot_id ?? "unavailable", 160)}`,
    `Snapshot header: asset_id=${catalogBrief(record.asset_id ?? "unavailable", 160)}`,
    ...portalRevisionSummaries("Snapshot revision", record.revisions),
    ...portalCandidateTimePointSummaries("snapshot", "evaluated_at", record.evaluated_at, "Snapshot time"),
    ...portalCandidateMonotonicSummaries("snapshot", "evaluate_monotonic", record.evaluate_monotonic).map((row) => row.replace("Quality monotonic", "Snapshot monotonic")),
  ];
  const links = catalogRecordWindow(record, "identity_links");
  if (links.omitted) rows.push(`Snapshot identity link: ${catalogOmitted(links.omitted, "link(s)")}`);
  for (const [index, link] of links.records.entries()) {
    const prefix = `Snapshot identity link: index=${index}`;
    for (const name of ["asset_id", "binding_id", "state", "revision"]) rows.push(`${prefix}; ${name}=${catalogBrief(link[name] ?? "unavailable", 160)}`);
    rows.push(...portalRecordEvidenceSummaries("Snapshot identity basis", `index=${index}`, { evidence: link.basis }));
  }
  const services = catalogRecordWindow(record, "services");
  if (services.omitted) rows.push(`Snapshot service: ${catalogOmitted(services.omitted, "service(s)")}`);
  for (const [index, service] of services.records.entries()) {
    const prefix = `Snapshot service: index=${index}`;
    for (const name of ["instance_id", "asset_id", "binding_id", "source_epoch_id", "driver_generation", "qualification", "availability", "revision"]) rows.push(`${prefix}; ${name}=${catalogBrief(service[name] ?? "unavailable", 160)}`);
    const definition = isPlainRecord(service.definition) ? service.definition : {};
    const pack = isPlainRecord(definition.pack) ? definition.pack : {};
    for (const [name, value] of [["pack_id", pack.id], ["pack_version", pack.version], ["definition_id", definition.id], ["definition_version", definition.version]]) rows.push(`${prefix}; ${name}=${catalogBrief(value ?? "unavailable", 160)}`);
  }
  const capabilities = catalogRecordWindow(record, "capabilities");
  if (capabilities.omitted) rows.push(`Snapshot capability: ${catalogOmitted(capabilities.omitted, "capability(s)")}`);
  for (const [index, capability] of capabilities.records.entries()) {
    const prefix = `Snapshot capability: index=${index}`;
    for (const name of ["instance_id", "asset_id", "service_instance", "binding_id", "source_epoch_id", "driver_generation", "qualification", "availability", "revision"]) rows.push(`${prefix}; ${name}=${catalogBrief(capability[name] ?? "unavailable", 160)}`);
    const definition = isPlainRecord(capability.definition) ? capability.definition : {};
    const pack = isPlainRecord(definition.pack) ? definition.pack : {};
    for (const [name, value] of [["pack_id", pack.id], ["pack_version", pack.version], ["definition_id", definition.id], ["definition_version", definition.version]]) rows.push(`${prefix}; ${name}=${catalogBrief(value ?? "unavailable", 160)}`);
    const constraints = catalogRecordWindow(capability, "constraints");
    if (constraints.omitted) rows.push(`Snapshot capability constraint: index=${index}; ${catalogOmitted(constraints.omitted, "constraint(s)")}`);
    for (const [fieldIndex, field] of constraints.records.entries()) {
      const context = `capability=${index}; field=${fieldIndex}; id=${catalogBrief(field.id ?? "unavailable", 96)}`;
      rows.push(`Snapshot capability constraint: ${context}`);
      rows.push(...portalCandidateValueSummaries(context, field.value).map((row) => row.replace("Quality value", "Snapshot capability constraint value")));
    }
    rows.push(...portalRecordEvidenceSummaries("Snapshot capability activation evidence", `index=${index}`, { evidence: capability.activation_evidence }));
  }
  return rows;
}

function portalEvaluationHeaderSummaries(evaluation) {
  const record = isPlainRecord(evaluation) ? evaluation : {};
  const context = isPlainRecord(record.context) ? record.context : {};
  return [
    `Evaluation header: contract=${catalogBrief(record.contract ?? "unavailable", 160)}`,
    `Evaluation header: snapshot_id=${catalogBrief(record.snapshot_id ?? "unavailable", 160)}`,
    ...portalRevisionSummaries("Evaluation revision", record.revisions),
    `Evaluation header: evaluation_digest=${catalogBrief(record.evaluation_digest ?? "unavailable", 160)}`,
    ...portalCandidateTimePointSummaries("evaluation", "context.evaluated_at", context.evaluated_at, "Evaluation time"),
    ...portalCandidateMonotonicSummaries("evaluation", "context.evaluate_monotonic", context.evaluate_monotonic).map((row) => row.replace("Quality monotonic", "Evaluation monotonic")),
  ];
}

// An asset can hold several resources of one kind. The key of a fact names the
// resource that it is about. A fact is in the scope of a resource when the
// qualified relations and the anchors of the asset connect the two without a
// sibling between them. peers are the other rows of the asset that are siblings
// whatever their kind. Without a sibling, every fact of the asset is in the scope.
// A resource that only another source publishes is apart as well, with what is
// connected to it alone. If the asset holds no other sibling, the facts that name
// none of those stay in the scope, as in the report of the row.
// A dimension can also qualify a fact, and its text can equal an identifier. The
// host knows which dimension names a resource. For a key with identifiers on both
// sides, the report of the row therefore decides: it cites no fact of a sibling.
function resourceFactScope(resource, peers = []) {
  const own = resource.resource_id, snapshot = resource.source.snapshot;
  const resources = catalogRecords(snapshot?.resources);
  const kind = resources.find((row) => row.resource_id === own)?.kind;
  const siblings = new Set(peers.filter((id) => id !== own));
  for (const row of resources) if (row.resource_id !== own && row.state === "current" && kind !== undefined && row.kind === kind) siblings.add(row.resource_id);
  const crowded = siblings.size > 0, foreign = foreignResources(snapshot, resource.source.binding_id);
  for (const row of resources) if (row.resource_id !== own && row.state === "current" && foreign.has(row.resource_id)) siblings.add(row.resource_id);
  if (!siblings.size) return () => true;
  const edges = new Map();
  const connect = (a, b) => { for (const [from, to] of [[a, b], [b, a]]) edges.set(from, [...(edges.get(from) ?? []), to]); };
  for (const relation of catalogRecords(snapshot?.relations)) if (relation.state === "qualified") connect(relation.from, relation.to);
  for (const row of resources) if (row.anchor?.parent) connect(row.resource_id, row.anchor.parent);
  const reach = (from, apart) => {
    const reached = new Set(from);
    for (const id of reached) for (const other of edges.get(id) ?? []) if (!apart.has(other)) reached.add(other);
    return reached;
  };
  const scope = reach([own], siblings);
  const others = new Set([...(crowded ? [...siblings, ...resources.map((row) => row.resource_id)] : reach(siblings, new Set([own])))].filter((id) => !scope.has(id)));
  const reported = new Set(catalogRecords(resource.source.projection?.dispositions).flatMap((entry) => catalogRecords(entry.source_keys)).map(factKeyIdentity));
  return (key) => {
    const texts = catalogRecords(key?.dimensions).filter((dimension) => dimension.value?.kind === "text").map((dimension) => dimension.value.text);
    const named = texts.some((text) => scope.has(text));
    return (named || !crowded) && (!texts.some((text) => others.has(text)) || (named && reported.has(factKeyIdentity(key))));
  };
}

// The resources of the asset that other sources publish and the source of the
// binding does not. The host leaves their facts out of the report of the row.
function foreignResources(snapshot, binding) {
  return publishedResources(snapshot, binding).foreign;
}

// own holds the resources that the source of the binding publishes, and foreign
// those that only other sources publish.
function publishedResources(snapshot, binding) {
  const sources = new Map(catalogRecords(snapshot?.bindings).map((row) => [row.binding_id, row.source_id]));
  const source = sources.get(binding), own = new Set(), foreign = new Set();
  if (source === undefined) return { own, foreign };
  const published = (id, by) => (by === source ? own : foreign).add(id);
  for (const row of catalogRecords(snapshot?.resources)) if (row.origin?.source_id) published(row.resource_id, row.origin.source_id);
  for (const link of catalogRecords(snapshot?.identity_links)) {
    if (link.resource && link.state === "qualified" && sources.has(link.binding_id)) published(link.resource, sources.get(link.binding_id));
  }
  return { own, foreign: new Set([...foreign].filter((id) => !own.has(id))) };
}

// The shared read gives null for the absent members of a value, and a report
// leaves them out. This compares the members that both have.
function factKeyIdentity(key) {
  return semanticKey([key.pack_id, key.pack_version, key.fact_id,
    catalogRecords(key.dimensions).map(({ id, value }) => [id, value?.kind, value?.[value?.kind]])]);
}

// The shared read has one outcome for a fact definition on the whole asset, so
// an expired reading of a sibling withholds it for every resource. The report of
// the row accounts for the facts of the row alone. It states the mapping and not
// the state of the fact, so it decides only for a fact that is usable by itself:
// the shared read withholds an open conflict and a pending source for a cause of
// the fact's own.
function rowFactDispositions(resource, key) {
  const own = factKeyIdentity(key);
  return catalogRecords(resource.source.projection?.dispositions).filter((entry) => entry.kind === "fact" &&
    catalogRecords(entry.source_keys).some((source) => factKeyIdentity(source) === own));
}

// An explicit selection names one candidate of a conflict.
function factWithheldByItself(fact, selections = []) {
  return (!selections.length && catalogRecords(fact.conflicts).some((conflict) => conflict.state === "open")) ||
    fact.candidates.some((candidate) => candidate.quality?.reasons?.includes("unknown_pending_normative_source"));
}

// The resources of the asset that the page of the row asks for, as the host decides
// it: by the identifier, or by a kind or a slot if the source of the row publishes
// the resource or the service on it, in any state of the service and the capability.
// A resource that has no row for its state is one of them. The slot is the last word
// of the service, which a group without a field does not state.
function askedResources(catalog, resource) {
  const page = catalogContributionKey(resource), snapshot = resource.source.snapshot;
  const descriptor = catalogRecords(catalog.descriptors).find((row) => catalogContributionKey(row) === page);
  const resources = catalogRecords(snapshot?.resources), identifiers = new Set(resources.map((row) => row.resource_id));
  const contexts = new Set(catalogRecords(descriptor?.groups).map((group) => group.resource_context));
  const { own } = publishedResources(snapshot, resource.source.binding_id);
  const sources = new Map(catalogRecords(snapshot?.bindings).map((row) => [row.binding_id, row.source_id]));
  const source = sources.get(resource.source.binding_id), slots = new Map();
  for (const row of catalogRecords(snapshot?.services)) {
    if (!row.resource || source === undefined || sources.get(row.binding_id) !== source) continue;
    slots.set(row.resource, [...(slots.get(row.resource) ?? []), String(row.definition?.id).split(".").at(-1)]);
  }
  const asks = (context) => contexts.has(context) && !identifiers.has(context);
  return resources.filter((row) => contexts.has(row.resource_id) || (asks(row.kind) && (own.has(row.resource_id) || slots.has(row.resource_id))) ||
    (slots.get(row.resource_id) ?? []).some(asks));
}

// The rows of the same page or service on the asset, and the current resources that
// the page asks for and that have no row. The report of each row leaves out the facts
// of the others.
function resourcePeers(catalog, resource) {
  const page = catalogContributionKey(resource);
  return [...catalog.resources.filter((row) => row.source.asset_id === resource.source.asset_id &&
    (row.service_id === resource.service_id || catalogContributionKey(row) === page)).map(catalogResourceKey),
  ...askedResources(catalog, resource).filter((row) => row.state === "current").map((row) => row.resource_id)];
}

// The resources that have or had a row of the same page or service on the asset. A
// row ends with its device, but the snapshot holds the withdrawn service as long as
// it holds a retained observation of it.
function pastResourcePeers(catalog, resource) {
  const page = catalogContributionKey(resource);
  const descriptor = catalogRecords(catalog.descriptors).find((row) => catalogContributionKey(row) === page);
  const services = new Set([resource.service_id]);
  if (Array.isArray(descriptor?.fields)) for (const group of catalogRecords(descriptor.groups)) for (const field of bindingFields(descriptor, group).slice(0, 1)) services.add(field.service_ref.id);
  const named = catalogRecords(resource.source.snapshot?.services).filter((row) => row.resource && services.has(row.definition?.id));
  return [...resourcePeers(catalog, resource), ...named.map((row) => row.resource), ...askedResources(catalog, resource).map((row) => row.resource_id)];
}

// A retained observation outlives its source, so the devices that are left do not
// tell whose it is. Its own records do: the key names its resource, and the identity
// link of its binding names the resource that was observed, which is the same one or
// one that it is anchored to. An observation is of this resource when the key names
// the resource, a component of it, or a resource that is related to one of those.
// Another device is none of them in any state: one of the same kind, a peer, or one
// that only another source publishes. peers are those of pastResourcePeers.
function resourceRetainedScope(resource, peers = []) {
  const own = resource.resource_id, snapshot = resource.source.snapshot;
  const records = new Map(catalogRecords(snapshot?.resources).map((row) => [row.resource_id, row]));
  const links = new Map(catalogRecords(snapshot?.identity_links).map((row) => [row.binding_id, row.resource]));
  const kind = records.get(own)?.kind;
  const siblings = new Set(peers);
  for (const row of records.values()) if (kind !== undefined && row.kind === kind) siblings.add(row.resource_id);
  siblings.delete(own);
  const apart = new Set([...siblings, ...foreignResources(snapshot, resource.source.binding_id)]);
  const parts = new Set([own]);
  for (const id of parts) for (const row of records.values()) {
    if (row.anchor?.parent === id && !["equipment", "function"].includes(row.anchor.class) && !apart.has(row.resource_id)) parts.add(row.resource_id);
  }
  const scope = new Set(parts);
  const relate = (id) => { if (records.get(id)?.state === "current" && !apart.has(id)) scope.add(id); };
  relate(records.get(own)?.anchor?.parent);
  for (const relation of catalogRecords(snapshot?.relations)) {
    if (relation.state !== "qualified") continue;
    if (parts.has(relation.from)) relate(relation.to);
    if (parts.has(relation.to)) relate(relation.from);
  }
  const observedThrough = (id, link) => {
    const chain = new Set();
    for (let at = id; at && !chain.has(at); at = records.get(at)?.anchor?.parent) chain.add(at);
    return chain.has(link);
  };
  return (candidate) => {
    const texts = catalogRecords(candidate?.key?.dimensions).filter((dimension) => dimension.value?.kind === "text").map((dimension) => dimension.value.text);
    const link = links.get(candidate?.binding_id);
    // A key without a name tells nothing, so only the link or a lone device decides.
    if (!texts.length) return link ? scope.has(link) : !siblings.size;
    // A qualifier can have the identifier of a resource, and then the link decides.
    const others = texts.filter((text) => records.has(text) && !scope.has(text));
    return texts.some((text) => scope.has(text) && (!link || observedThrough(text, link))) &&
      (!others.length || Boolean(link && !others.some((text) => observedThrough(text, link))));
  };
}

function retainedCandidate(entry) {
  return isPlainRecord(entry.observation) && isPlainRecord(entry.observation.candidate) ? entry.observation.candidate : entry.candidate;
}

// The record with the retained observations of the resource, and the number of the
// others.
function scopedRetained(record, inScope) {
  const all = Array.isArray(record?.retained_observations) ? record.retained_observations : [];
  const own = all.filter((entry) => !isPlainRecord(entry) || inScope(retainedCandidate(entry)));
  return { record: { ...record, retained_observations: own }, left: all.length - own.length };
}

function catalogRecords(rows) {
  return Array.isArray(rows) ? rows.filter(isPlainRecord) : [];
}

function portalCatalogResourceDetailRows(resource, fields, actions, peers = [], pastPeers = peers) {
  const inScope = resourceFactScope(resource, peers);
  const allFacts = Array.isArray(resource.source.snapshot.facts) ? resource.source.snapshot.facts : [];
  const facts = allFacts.filter((fact) => !isPlainRecord(fact) || inScope(fact.key));
  const snapshot = { ...resource.source.snapshot, facts };
  const retainedInScope = resourceRetainedScope(resource, pastPeers);
  const addRetained = (label, record, summaries) => {
    const { record: own, left } = scopedRetained(record, retainedInScope);
    for (const summary of summaries(own)) rows.push({ tag: "p", text: summary });
    if (left) rows.push({ tag: "p", text: `${label}: ${left} observation(s) are not shown to be of this resource and are not listed` });
  };
  const rows = [
    { tag: "p", text: `Resource state: state=${catalogBrief(resource.state, 80)}` },
    { tag: "p", text: `Resource service: service_id=${catalogBrief(resource.service_id, 160)}` },
    { tag: "p", text: `Resource capability: capability_id=${catalogBrief(resource.capability_id, 160)}` },
    { tag: "p", text: `Resource contribution: driver_id=${catalogBrief(resource.contribution_driver_id, 96)}; manifest_id=${catalogBrief(resource.contribution_manifest_id, 96)}; manifest_version=${catalogBrief(resource.contribution_manifest_version, 48)}` },
    { tag: "p", text: `Capture: asset=${catalogBrief(resource.source.asset_id, 80)}; snapshot=${catalogBrief(resource.source.snapshot_id, 80)}; revision=${catalogBrief(resource.source.revision, 160)}; driver_generation=${catalogBrief(resource.source.driver_generation, 48)}` },
    { tag: "p", text: `Capture binding: binding_id=${catalogBrief(resource.source.binding_id, 160)}` },
    { tag: "p", text: `Capture epoch: source_epoch=${catalogBrief(resource.source.source_epoch, 160)}` },
    { tag: "p", text: `Capture evaluation: evaluation_digest=${catalogBrief(resource.source.evaluation_digest, 160)}` },
  ];
  for (const summary of portalSnapshotHeaderSummaries(resource.source.snapshot)) rows.push({ tag: "p", text: summary });
  for (const summary of portalEvaluationHeaderSummaries(resource.source.evaluation)) rows.push({ tag: "p", text: summary });
  for (const summary of portalEvaluationSummaries(resource.source.evaluation)) rows.push({ tag: "p", text: summary });
  addRetained("Retained evaluation", resource.source.evaluation, portalEvaluationRetainedSummaries);
  for (const summary of portalQualitySummaries(snapshot)) rows.push({ tag: "p", text: summary });
  if (facts.length < allFacts.length) rows.push({ tag: "p", text: `Fact envelope: ${allFacts.length - facts.length} fact(s) name no part of this resource and are not listed` });
  for (const summary of portalLifecycleSummaries(resource.source.snapshot)) rows.push({ tag: "p", text: summary });
  for (const summary of portalProjectionSummaries(resource.source.projection)) rows.push({ tag: "p", text: summary });
  for (const summary of portalSelectionSummaries(resource.source.selections)) rows.push({ tag: "p", text: summary });
  for (const summary of portalConflictSummaries(snapshot)) rows.push({ tag: "p", text: summary });
  addRetained("Retained observation", resource.source.snapshot, portalRetainedSummaries);
  for (const field of fields) rows.push({ tag: "p", className: "portal-catalog-field", text: `${catalogBrief(field.definition_id, 80)}=${(field.value?.kind === "quantity" ? formatContributionValue(field.value, field.quantity_kind) : `${catalogBrief(field.value, 128)} ${catalogBrief(field.unit_id, 64)}`)}; quality=${catalogBrief(field.quality, 64)}; projection=${catalogBrief(field.projection, 64)}` });
  for (const action of actions) {
    if (!action.discoverable) continue;
    rows.push({ tag: "button", className: "button portal-catalog-action", action: true, text: `Action: ${catalogBrief(action.id, 96)}; server_enabled=${action.enabled ? "true" : "false"}${action.reason ? `; reason=${catalogBrief(action.reason, 160)}` : ""}; read-only` });
  }
  return rows;
}

function portalCatalogBaseNodeBudget(catalog) {
  let nodes = 1; // catalog grid root
  nodes += catalog.domains.length * 3; // each domain section, heading and source state
  nodes += Math.min(catalog.resources.length, PORTAL_CATALOG_MAX_RESOURCES) * 3; // compact resource article, identity and state
  if (catalog.resources.length > PORTAL_CATALOG_MAX_RESOURCES) nodes += 1; // listed range
  nodes += 2 + portalCatalogMetadataSummaries(catalog).length;
  const contributions = portalContributionWindow(catalog);
  nodes += 2 + contributions.records.reduce((count, contribution) => count + portalContributionSummaries(contribution).length, 0);
  if (contributions.omitted > 0) nodes += 1;
  if (catalog.quarantines.length > 0) nodes += 2 + catalog.quarantines.length;
  if (catalog.resources.length > 0) nodes += 9; // selected detail section, heading/status and two three-node pagers
  return nodes;
}

function portalCatalogEvidencePageSize(catalog) {
  // The catalog body is itself a live DOM node outside the rendered grid.
  return Math.min(PORTAL_CATALOG_MAX_EVIDENCE_PAGE_ROWS, PORTAL_CATALOG_MAX_NODES - 1 - portalCatalogBaseNodeBudget(catalog));
}

function portalCatalogNodeBudget(catalog) {
  const base = portalCatalogBaseNodeBudget(catalog);
  if (catalog.resources.length === 0) return base;
  return base + Math.max(0, portalCatalogEvidencePageSize(catalog));
}

function beginPortalCatalogRequestAbort(lifecycleAbort) {
  const controller = new AbortController();
  let timedOut = false;
  const abortForLifecycle = () => controller.abort();
  if (lifecycleAbort?.signal?.aborted) {
    controller.abort();
  } else {
    lifecycleAbort?.signal?.addEventListener?.("abort", abortForLifecycle, { once: true });
  }
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, PORTAL_CATALOG_TIMEOUT_MS);
  return {
    controller,
    get timedOut() { return timedOut; },
    abort() { controller.abort(); },
    cleanup() {
      clearTimeout(timer);
      lifecycleAbort?.signal?.removeEventListener?.("abort", abortForLifecycle);
    },
  };
}

// L7 decode catalog-canonical enums. Source of truth:
// helianthus-ebusreg/catalog/ebusstandard/identity.go — Direction and
// TelegramClass constants. Any form value outside these sets is
// rejected client-side by the decode submit handler (fail-closed)
// because the backend matcher would return UNKNOWN_COMMAND.
//
// NOTE: These values intentionally use the catalog identity enums
// (request / response / addressed / broadcast / initiator_initiator /
// controller_broadcast) and NEVER the legacy initiator/responder-coded
// terminology banned project-wide by ci_local.sh.
const L7_DECODE_DIRECTIONS = new Set(["request", "response"]);
const L7_DECODE_FRAME_TYPES = new Set([
  "addressed",
  "broadcast",
  "initiator_initiator",
  "controller_broadcast",
]);

// The pages that a driver describes. A page is in the navigation while the
// admitted catalog lists its member.
const DRIVER_PAGES = [
  { name: "explorer", section: "section-explorer", member: "explorer_scan_start" },
  { name: "l7-catalog", section: "section-l7-catalog", member: "standard_services" },
];
const DRIVER_PAGE_POLL_INTERVAL_MS = 5000;

// The message of a failed native call: a refusal carries a code and a message,
// a failed read carries its text alone.
function nativeFailure(reply) {
  const failure = reply.errors[0];
  return typeof failure === "string" ? failure : failure?.message || failure?.code || "request failed";
}

function decodeNativeJSON(text) {
  return JSON.parse(new TextDecoder().decode(Uint8Array.from(atob(text), (c) => c.charCodeAt(0))));
}

// parsePBFilterValue validates an operator-entered PB filter string and
// returns the trimmed raw token on success, or null on malformed input.
//
// The standard methods take numbers. Smart detection:
//   - "0x" / "0X" prefix  → parse remainder as hex byte (0x00..0xFF)
//   - otherwise           → parse as decimal byte (0..255)
// The returned token is read with Number(), which follows the same rule.
//
// Shape check:
//   - With 0x/0X prefix: 1–2 hex digits.
//   - Without prefix: 1–3 decimal digits, range-checked [0,255].
// Bare hex (e.g. "ff") is REJECTED — operators must type "0xff".
// The null return signals the caller to fail closed — surface an inline
// error and SUPPRESS the fetch, rather than fall back to an unfiltered
// list.
function parsePBFilterValue(raw) {
  if (typeof raw !== "string") return null;
  const s = raw.trim();
  if (s === "") return null;
  // Hex form: 0x-prefixed, 1-2 hex digits.
  if (/^(0x|0X)[0-9a-fA-F]{1,2}$/.test(s)) return s;
  // Decimal form: 1-3 digits in [0,255].
  if (/^[0-9]{1,3}$/.test(s)) {
    const n = Number(s);
    if (Number.isInteger(n) && n >= 0 && n <= 255) return s;
  }
  return null;
}

function loadTheme() {
  const stored = localStorage.getItem(THEME_KEY);
  if (stored === "light" || stored === "dark") {
    return stored;
  }
  return "dark";
}

function setTheme(theme) {
  document.documentElement.setAttribute("data-theme", theme);
  localStorage.setItem(THEME_KEY, theme);
}

function escapeHtml(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

// configRecoveryText shows the recovery schedule a driver in backoff reports:
// when its next attempt is due, which attempt that is, and the last failure. It
// is empty for a driver without a valid schedule.
function configRecoveryText(recovery) {
  const attempt = recovery?.attempt;
  const due = recovery?.next_attempt_at;
  if (!Number.isInteger(attempt) || attempt < 1 || typeof due !== "string" || due === "") return "";
  const failureClass = recovery.last_failure_class;
  const cause = recovery.last_failure_cause;
  const failure = typeof failureClass === "string" && failureClass !== ""
    ? `; Last failure: ${escapeHtml(failureClass)}${typeof cause === "string" && cause !== "" ? ` (${escapeHtml(cause)})` : ""}`
    : "";
  return `; Next attempt: ${escapeHtml(due)} (attempt ${attempt})${failure}`;
}

// configFailureText shows why a failed driver failed. It is empty for a driver
// without a reported cause.
function configFailureText(failure) {
  const failureClass = failure?.class;
  if (typeof failureClass !== "string" || failureClass === "") return "";
  const cause = failure.cause;
  return `; Failure: ${escapeHtml(failureClass)}${typeof cause === "string" && cause !== "" ? ` (${escapeHtml(cause)})` : ""}`;
}

function formatFixed(value, digits = 1) {
  const number = Number(value);
  if (!Number.isFinite(number)) {
    return "n/a";
  }
  return number.toFixed(digits);
}

function formatTemperature(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) {
    return "n/a";
  }
  return `${number.toFixed(1)}°C`;
}

function formatPercent(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) {
    return "n/a";
  }
  return `${number.toFixed(0)}%`;
}

function formatToggle(value) {
  if (value === true) {
    return "on";
  }
  if (value === false) {
    return "off";
  }
  return "n/a";
}

function formatYesNo(value) {
  if (value === true) {
    return "yes";
  }
  if (value === false) {
    return "no";
  }
  return "n/a";
}

// Typed shared-read selection uses aliases to restore public SemReg member names.
const PORTAL_SEMANTIC_QUERY = `query PortalSemanticContributions($asset_ids: [ID!]!) { semantic_snapshot(asset_ids: $asset_ids) { assets { ...ReadAssetSnapshotRead } } }
fragment ReadAssetSnapshotRead on AssetSnapshotRead { asset_id: asset_id snapshot { ...ReadSemanticSnapshot } evaluation { ...ReadSemanticEvaluationView } projection { ...ReadSemanticProjectionReport } selections { ...ReadSemanticSelection } unavailable_reason: unavailableReason }
fragment ReadSemanticSnapshot on SemanticSnapshot { contract snapshot_id: snapshotId asset_id: asset_id revisions { ...ReadSemanticRevisionVector } evaluated_at: evaluatedAt { ...ReadSemanticTimePoint } evaluate_monotonic: evaluateMonotonic { ...ReadSemanticMonotonicPoint } sources { ...ReadSemanticSourceDescriptor } bindings { ...ReadSemanticNativeBinding } identity_links: identityLinks { ...ReadSemanticIdentityLink } facts { ...ReadSemanticFactEnvelope } retained_observations: retainedObservations { ...ReadSemanticRetainedObservationRecord } services { ...ReadSemanticServiceInstance } capabilities { ...ReadSemanticCapabilityInstance } fences { ...ReadSemanticGenerationFence } cursors { ...ReadSemanticPublicationCursor } }
fragment ReadSemanticRevisionVector on SemanticRevisionVector { semantic identity facts services capabilities }
fragment ReadSemanticTimePoint on SemanticTimePoint { unix_nanoseconds: unixNanoseconds clock_id: clockId uncertainty_ns: uncertaintyNs }
fragment ReadSemanticMonotonicPoint on SemanticMonotonicPoint { clock_epoch_id: clockEpochId nanoseconds }
fragment ReadSemanticSourceDescriptor on SemanticSourceDescriptor { source_id: sourceId source_epoch_id: sourceEpochId protocol_id: protocolId profile_id: profileId profile_version: profileVersion registry_evidence: registryEvidence { ...ReadSemanticEvidenceRef } started_at: startedAt { ...ReadSemanticTimePoint } state revision }
fragment ReadSemanticEvidenceRef on SemanticEvidenceRef { owner kind digest contract access redaction }
fragment ReadSemanticNativeBinding on SemanticNativeBinding { binding_id: binding_id asset_id: asset_id source_id: sourceId source_epoch_id: sourceEpochId driver_generation: driverGeneration native_resource: nativeResource { ...ReadSemanticEvidenceRef } state revision }
fragment ReadSemanticIdentityLink on SemanticIdentityLink { asset_id: asset_id binding_id: binding_id state basis { ...ReadSemanticEvidenceRef } revision }
fragment ReadSemanticFactEnvelope on SemanticFactEnvelope { asset_id: asset_id key { ...ReadSemanticFactKey } candidates { ...ReadSemanticFactCandidate } conflicts { ...ReadSemanticConflict } revision }
fragment ReadSemanticFactKey on SemanticFactKey { pack_id: packId pack_version: packVersion fact_id: factId dimensions { ...ReadSemanticDimension } }
fragment ReadSemanticDimension on SemanticDimension { id value { ...ReadSemanticValue } }
fragment ReadSemanticValue on SemanticValue { kind quantity { ...ReadSemanticQuantity } boolean text symbol { ...ReadSemanticSymbol } symbols { ...ReadSemanticSymbol } time { ...ReadSemanticTimePoint } }
fragment ReadSemanticQuantity on SemanticQuantity { number { ...ReadSemanticDecimal } unit }
fragment ReadSemanticDecimal on SemanticDecimal { coefficient exponent10 }
fragment ReadSemanticSymbol on SemanticSymbol { namespace token known }
fragment ReadSemanticFactCandidate on SemanticFactCandidate { candidate_id: candidateId key { ...ReadSemanticFactKey } value { ...ReadSemanticValue } quality { ...ReadSemanticQuality } times { ...ReadSemanticTimes } freshness_policy: freshnessPolicy { ...ReadSemanticFreshnessPolicy } binding_id: binding_id source_epoch_id: sourceEpochId driver_generation: driverGeneration origin { ...ReadSemanticOriginRef } causal { ...ReadSemanticCausalContext } evidence { ...ReadSemanticEvidenceRef } derivation { ...ReadSemanticDerivation } revision }
fragment ReadSemanticQuality on SemanticQuality { assertion qualification promotion validity availability freshness reasons }
fragment ReadSemanticTimes on SemanticTimes { phenomenon_at: phenomenonAt { ...ReadSemanticTimePoint } source_at: sourceAt { ...ReadSemanticTimePoint } received_at: receivedAt { ...ReadSemanticTimePoint } receipt_monotonic: receiptMonotonic { ...ReadSemanticMonotonicPoint } evaluated_at: evaluatedAt { ...ReadSemanticTimePoint } evaluate_monotonic: evaluateMonotonic { ...ReadSemanticMonotonicPoint } }
fragment ReadSemanticFreshnessPolicy on SemanticFreshnessPolicy { policy_id: policyId version fresh_for_ns: freshForNs retain_for_ns: retainForNs max_wall_uncertainty_ns: maxWallUncertaintyNs }
fragment ReadSemanticOriginRef on SemanticOriginRef { origin_id: originId kind source_id: sourceId source_epoch_id: sourceEpochId binding_id: binding_id evidence { ...ReadSemanticEvidenceRef } }
fragment ReadSemanticCausalContext on SemanticCausalContext { origin { ...ReadSemanticOriginRef } correlation_id: correlationId parent_correlation_id: parentCorrelationId hop_count: hopCount max_hops: maxHops first_seen_at: firstSeenAt { ...ReadSemanticTimePoint } expires_at: expiresAt { ...ReadSemanticTimePoint } path }
fragment ReadSemanticDerivation on SemanticDerivation { algorithm version inputs { ...ReadSemanticDerivationInput } evidence { ...ReadSemanticEvidenceRef } }
fragment ReadSemanticDerivationInput on SemanticDerivationInput { candidate_id: candidateId candidate_revision: candidateRevision source_paths: sourcePaths { ...ReadSemanticSourcePathRef } }
fragment ReadSemanticSourcePathRef on SemanticSourcePathRef { binding_id: binding_id source_id: sourceId source_epoch_id: sourceEpochId driver_generation: driverGeneration }
fragment ReadSemanticConflict on SemanticConflict { conflict_id: conflictId kind candidates evidence { ...ReadSemanticEvidenceRef } state }
fragment ReadSemanticRetainedObservationRecord on SemanticRetainedObservationRecord { contract candidate { ...ReadSemanticFactCandidate } removal }
fragment ReadSemanticServiceInstance on SemanticServiceInstance { instance_id: instanceId asset_id: asset_id definition { ...ReadSemanticDefinitionRef } binding_id: binding_id source_epoch_id: sourceEpochId driver_generation: driverGeneration qualification availability revision }
fragment ReadSemanticDefinitionRef on SemanticDefinitionRef { pack { ...ReadSemanticPackRef } id version }
fragment ReadSemanticPackRef on SemanticPackRef { id version }
fragment ReadSemanticCapabilityInstance on SemanticCapabilityInstance { instance_id: instanceId asset_id: asset_id service_instance: serviceInstance definition { ...ReadSemanticDefinitionRef } binding_id: binding_id source_epoch_id: sourceEpochId driver_generation: driverGeneration qualification availability constraints { ...ReadSemanticTypedField } activation_evidence: activationEvidence { ...ReadSemanticEvidenceRef } revision }
fragment ReadSemanticTypedField on SemanticTypedField { id value { ...ReadSemanticValue } }
fragment ReadSemanticGenerationFence on SemanticGenerationFence { source_id: sourceId source_epoch_id: sourceEpochId driver_generation: driverGeneration reason evidence { ...ReadSemanticEvidenceRef } revision }
fragment ReadSemanticPublicationCursor on SemanticPublicationCursor { source_id: sourceId source_epoch_id: sourceEpochId driver_generation: driverGeneration last_sequence: lastSequence last_batch_digest: lastBatchDigest fenced }
fragment ReadSemanticEvaluationView on SemanticEvaluationView { contract snapshot_id: snapshotId revisions { ...ReadSemanticRevisionVector } context { ...ReadSemanticEvaluationContext } facts { ...ReadSemanticEvaluatedFact } retained_observations: retainedObservations { ...ReadSemanticEvaluatedRetainedObservation } evaluation_digest: evaluationDigest }
fragment ReadSemanticEvaluationContext on SemanticEvaluationContext { evaluated_at: evaluatedAt { ...ReadSemanticTimePoint } evaluate_monotonic: evaluateMonotonic { ...ReadSemanticMonotonicPoint } }
fragment ReadSemanticEvaluatedFact on SemanticEvaluatedFact { candidate_id: candidateId candidate_revision: candidateRevision freshness effective_availability: effectiveAvailability }
fragment ReadSemanticEvaluatedRetainedObservation on SemanticEvaluatedRetainedObservation { observation { ...ReadSemanticRetainedObservationRecord } freshness }
fragment ReadSemanticProjectionReport on SemanticProjectionReport { contract manifest { ...ReadSemanticProjectionManifest } snapshot_id: snapshotId revisions { ...ReadSemanticRevisionVector } requested { ...ReadSemanticRequestedItem } dispositions { ...ReadSemanticProjectionDisposition } causal { ...ReadSemanticCausalContext } }
fragment ReadSemanticProjectionManifest on SemanticProjectionManifest { target_id: targetId target_version: targetVersion kernel_version: kernelVersion pack_versions: packVersions { ...ReadSemanticPackRef } mapping_revision: mappingRevision }
fragment ReadSemanticRequestedItem on SemanticRequestedItem { item_id: itemId kind }
fragment ReadSemanticProjectionDisposition on SemanticProjectionDisposition { kind item_id: itemId outcome source_keys: sourceKeys { ...ReadSemanticFactKey } loss { ...ReadSemanticLossDetail } reason }
fragment ReadSemanticLossDetail on SemanticLossDetail { kind source_items: sourceItems description reversible }
fragment ReadSemanticSelection on SemanticSelection { contract snapshot_id: snapshotId revisions { ...ReadSemanticRevisionVector } evaluation_digest: evaluationDigest context { ...ReadSemanticEvaluationContext } key { ...ReadSemanticFactKey } policy_id: policyId policy_version: policyVersion selected_candidate: selectedCandidate candidate_revision: candidateRevision presentation_only: presentationOnly }`;

function semanticEndpoint(value) {
  return typeof value === "string" && /^\/(?!\/)/.test(value) &&
    !/[\\%?#\s]/.test(value) && !value.split("/").some((part) => part === "." || part === "..") && !value.includes("//");
}

// Bootstrap endpoints are host-composed, already external same-origin paths
// (served prefix included). Use them verbatim; an absent or malformed value
// leaves the feature unavailable instead of falling back to a root path that a
// path-prefix proxy such as Home Assistant Ingress cannot route.
function bootstrapEndpoint(value) {
  return semanticEndpoint(value) ? value : "";
}

function semanticKey(value) {
  if (Array.isArray(value)) return `[${value.map(semanticKey).join(",")}]`;
  if (isPlainRecord(value)) return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${semanticKey(value[key])}`).join(",")}}`;
  return JSON.stringify(value);
}

function semanticSourceMatches(resource, asset) {
  const source = resource.source, snapshot = asset?.snapshot;
  const revisions = ["semantic", "identity", "facts", "services", "capabilities"];
  if (!snapshot || asset.asset_id !== source.asset_id || snapshot.asset_id !== source.asset_id ||
      snapshot.snapshot_id !== source.snapshot_id || !revisions.every((key) =>
        typeof snapshot.revisions?.[key] === "string" && snapshot.revisions[key] === source.snapshot.revisions?.[key])) return false;
  if (![asset.evaluation, asset.projection, ...asset.selections].every((record) =>
    record?.snapshot_id === snapshot.snapshot_id && semanticKey(record.revisions) === semanticKey(snapshot.revisions))) return false;
  if (!asset.selections.every((selection) => selection.evaluation_digest === asset.evaluation.evaluation_digest)) return false;
  return snapshot.bindings?.some((binding) => binding.asset_id === asset.asset_id && binding.state === "current" &&
    binding.binding_id === source.binding_id && binding.source_epoch_id === source.source_epoch &&
    typeof binding.driver_generation === "string" && binding.driver_generation === source.driver_generation);
}

// Display rules apply only to the presentation; quantity and its exact SI
// decimal remain untouched in the source records and in the detail text.
function displayQuantity(quantity, quantityKind) {
  const number = quantity?.number;
  if (!number || !/^-?\d+$/.test(number.coefficient) || !Number.isInteger(number.exponent10) || typeof quantity.unit !== "string") return "unknown";
  const si = `${number.coefficient}e${number.exponent10} ${quantity.unit}`;
  const value = Number(`${number.coefficient}e${number.exponent10}`);
  if (!Number.isFinite(value)) return si;
  const rules = {
    "unit.joule": ["kWh", () => value / 3600000],
    "unit.kelvin": quantityKind === "temperature_point" ? ["°C", () => value - 273.15] : quantityKind === "temperature_difference" ? ["K", () => value] : null,
    "unit.ratio": quantityKind === "percentage" && value >= 0 && value <= 1 ? ["%", () => value * 100] : null,
    "unit.pascal": ["bar", () => value / 100000],
    "unit.cubic_metre_per_second": ["L/min", () => value * 60000],
    "unit.reciprocal_second": ["rpm", () => value * 60],
  };
  if (!Object.hasOwn(rules, quantity.unit) || !rules[quantity.unit]) return si;
  const [label, convert] = rules[quantity.unit];
  const display = convert();
  if (!Number.isFinite(display)) return si;
  return `${new Intl.NumberFormat("en", { maximumSignificantDigits: 15, useGrouping: false }).format(display)} ${label} (SI: ${si})`;
}

function formatContributionValue(value, quantityKind) {
  if (!value) return "unknown";
  switch (value.kind) {
    case "boolean": return typeof value.boolean === "boolean" ? String(value.boolean) : "unknown";
    case "text": return typeof value.text === "string" ? (value.text === "" ? "<empty>" : value.text) : "unknown";
    case "quantity": return displayQuantity(value.quantity, quantityKind);
    case "symbol": return value.symbol ? `${value.symbol.namespace}:${value.symbol.token} (known=${value.symbol.known})` : "unknown";
    case "symbols": return Array.isArray(value.symbols) ? value.symbols.map((symbol) => `${symbol.namespace}:${symbol.token} (known=${symbol.known})`).join(", ") : "unknown";
    case "time": return value.time ? `${value.time.unix_nanoseconds} (${value.time.clock_id})` : "unknown";
    default: return "unknown";
  }
}

function graphRelationState(relation) {
  if (relation.state === "conflict" || relation.coherence === "conflict") return "conflicting";
  if (relation.state === "candidate") return "candidate";
  return relation.state === "qualified" && relation.coherence === "coherent" && relation.in_plane !== false ? "current" : relation.coherence || relation.state;
}

function graphRelationText(relation) {
  const state = graphRelationState(relation);
  return `${relation.from}${state === "current" ? " → " : " / "}${relation.to} — ${relation.definition.id} (${state})`;
}

function resourceActions(catalog, id) {
  const resource = catalog?.resources.find((row) => row.resource_id === id);
  if (!resource) return [];
  return catalog.actions.filter((action) => action.discoverable && action.resource_id === id &&
    action.service_id === resource.service_id && action.capability_id === resource.capability_id &&
    catalogContributionKey(action) === catalogContributionKey(resource));
}

function contributionRendererRows(renderer, resource, catalog, asset, lens) {
  switch (renderer) {
    case "summary": return [];
    case "field_table": return ["Fields · Value · Quality"];
    case "state_strip": return [`State: ${resource.state}`];
    case "relationship_graph": return (lens?.relations ?? []).filter((relation) => relation.from === resource.resource_id || relation.to === resource.resource_id).map(graphRelationText);
    case "timeline": return [`Evaluation: ${asset.evaluation.context ? semanticKey(asset.evaluation.context) : "unknown"}`];
    case "evidence_table": return ["Evidence · Provenance · Projection"];
    case "session_controls": return resourceActions(catalog, resource.resource_id).map((action) => `Action: ${action.id}${action.enabled ? "" : " (unavailable)"}`);
  }
  return [];
}

function portalGraphSelection(catalog, kind, id) {
  if (kind === "lens") {
    const lens = catalog.lenses.find((row) => row.id === id);
    if (!lens) throw new Error("unknown catalog lens");
    return { field: "semantic_lens", args: { lens: lens.id, entry: { kind: "lens_roots", lens: lens.id }, direction: "both", depth: lens.max_depth } };
  }
  if (kind === "plane" && !catalog.planes.some((plane) => plane.id === id)) throw new Error("unknown catalog plane");
  return { field: "semantic_traversal", args: {
    planes: kind === "plane" ? [id] : catalog.planes.map((plane) => plane.id),
    entry: kind === "resource" ? { kind: "resource", resource: id } : { kind: "sites" },
    direction: kind === "resource" ? "both" : "outgoing", depth: PORTAL_GRAPH_MAX_DEPTH,
  } };
}

// SemReg identifies an element by these members alone.
function graphDefinitionKey({ owner, id, version }) {
  return semanticKey([owner.kind, owner.pack?.id, owner.pack?.version, owner.contract, owner.repository, id, version]);
}

function graphPackDefinitionKey(definition) {
  return graphDefinitionKey({ owner: { kind: "pack", pack: definition?.pack }, id: definition?.id, version: definition?.version });
}

function graphRelationPlanes(catalog) {
  return new Map(catalog.entries.filter((entry) => entry.element_kind === "relation")
    .map((entry) => [graphDefinitionKey(entry.ref), entry.planes]));
}

function resourceRelationsByPlane(catalog, relations) {
  const planesByDefinition = graphRelationPlanes(catalog);
  const grouped = new Map(catalog.planes.map((plane) => [plane.id, []]));
  for (const relation of relations) {
    for (const plane of planesByDefinition.get(graphDefinitionKey(relation.definition)) ?? []) grouped.get(plane)?.push(relation);
  }
  return grouped;
}

// The planes of a driver device that hold a graph.
function projectionPlanes(device) {
  return Array.isArray(device.projections) ? device.projections.filter((projection) => projection.edges?.length) : [];
}

function graphPartial(result) {
  const cut = result.cut ?? result;
  return cut.completeness === "partial" || Boolean(cut.not_included?.length || cut.excluded?.length || result.not_included?.length || result.frontier?.length || result.next_page);
}

const NO_HOSTED_DRIVER = "no hosted driver serves this request";

// TRV-5 and TRV-7 bound graph pages. Continuations use the returned cut and token.
const PORTAL_GRAPH_PAGE_SIZE = 4096;
const PORTAL_GRAPH_MAX_DEPTH = 32;

function graphArgument(value) {
  if (Array.isArray(value)) return `[${value.map(graphArgument).join(",")}]`;
  if (isPlainRecord(value)) return `{${Object.entries(value).map(([key, entry]) => `${key}:${graphArgument(entry)}`).join(",")}}`;
  return JSON.stringify(value);
}

const TARGET_CHECK_METHOD = "vaillant_capabilities";

function sameDriverInstance(a, b) {
  return a.namespace === b.namespace && a.instance === b.instance;
}

// Two drivers may list the same address. Such a device is named by its driver
// instance too, and by its ID when that instance lists the address twice.
function projectionDeviceKey(item, items) {
  const shared = items.filter((other) => other !== item && String(other.address) === String(item.address));
  if (!shared.length) return String(item.address);
  const key = `${item.driver}/${item.instance}/${item.address ?? item.device_id}`;
  const twice = item.address != null && shared.some((other) => other.driver === item.driver && other.instance === item.instance);
  return twice ? `${key}/${item.device_id}` : key;
}

function graphText(value) {
  return typeof value === "string" && value !== "";
}

function graphRows(value, valid) {
  return Array.isArray(value) && value.every((row) => isPlainRecord(row) && valid(row));
}

function graphDistinct(rows, key) {
  return new Set(rows.map(key)).size === rows.length;
}

// The closed vocabularies of SemReg for the members that the page shows or decides
// on, by record. A value outside its set would drop a row or state a wrong fact.
const GRAPH_VOCABULARY = {
  plane: { ID: ["physical", "energy", "hydraulic", "control", "diagnostic", "provenance"] },
  entry: {
    ElementKind: ["resource_kind", "relation", "dimension", "service", "fact", "capability", "operation", "effect_rule", "evidence_state", "lifecycle_state", "presentation", "event"],
    Disposition: ["member", "unsupported", "unknown"],
  },
  cut: { completeness: ["complete", "partial"] },
  omission: { reason: ["source_unavailable", "publication_withheld", "excluded", "ungraphed"] },
  frontier: { reason: ["depth_limit", "fanout_limit"] },
  // Only a qualified, coherent relation is a current edge.
  relation: {
    state: ["candidate", "qualified", "rejected", "conflict"],
    coherence: ["coherent", "stale", "dangling", "outside_cut", "excluded", "conflict"],
  },
  value: { kind: ["quantity", "boolean", "text", "symbol", "symbols", "time", "records"] },
  dimension: { kind: ["quantity", "boolean", "text", "symbol"] },
  quality: {
    assertion: ["observed", "inferred"],
    qualification: ["candidate", "qualified", "unsupported", "unknown", "rejected"],
    promotion: ["unpromoted", "promoted"],
    validity: ["good", "suspect", "bad", "unknown"],
    availability: ["available", "degraded", "unavailable", "withdrawn"],
    freshness: ["fresh", "stale", "expired", "unknown"],
  },
  origin: { kind: ["native_observation", "derived", "operator", "automation", "projection", "declared"] },
  evidence: { access: ["public", "authorized", "restricted"], redaction: ["none", "redacted", "metadata_only"] },
  // A conflict that no longer holds is absent, so no other state exists.
  conflict: { kind: ["value"], state: ["open"] },
};

function graphClosed(record, name) {
  return isPlainRecord(record) && Object.entries(GRAPH_VOCABULARY[name]).every(([member, values]) => values.includes(record[member]));
}

// SemReg keeps this namespace for what no pack declares.
function graphNative(id) {
  return id.startsWith("native.");
}

// The owner kind selects the only member that carries the owner's identity.
function graphOwner(owner) {
  const member = { pack: "pack", core: "contract", native: "repository" }[owner?.kind];
  if (["pack", "contract", "repository"].some((other) => other !== member && owner?.[other] !== undefined)) return false;
  switch (owner?.kind) {
    case "pack": return graphText(owner.pack?.id) && graphText(owner.pack.version);
    case "core": return owner.contract === "helianthus.semantic.kernel/v1";
    case "native": return graphText(owner.repository);
  }
  return false;
}

function graphReference(ref) {
  return graphText(ref?.id) && graphText(ref.version) && graphOwner(ref.owner);
}

// A resolved fact names the dimension that carries its subject; an unresolved one names
// none. A service names the kind of its subject, or else the anchor classes that it admits.
function graphSubject({ ElementKind, Fact, Service }) {
  if (ElementKind === "fact") return Fact?.Subject?.Status === "resolved" ? graphReference(Fact.Subject.Dimension) : Fact?.Subject?.Status === "unresolved" && Fact.Subject.Dimension === null;
  return ElementKind !== "service" || graphText(Service?.SubjectKind) ||
    (Service?.SubjectKind === "" && Array.isArray(Service.SubjectClasses) && Service.SubjectClasses.length > 0 && Service.SubjectClasses.every(graphText));
}

function graphMember(entry) {
  return graphSubject(entry) &&
    (entry.ElementKind !== "fact" || GRAPH_VOCABULARY.value.kind.includes(entry.Fact?.ValueKind)) &&
    (entry.ElementKind !== "capability" || graphReference(entry.Capability?.Service));
}

// SemReg gives planes, lenses and entries no wire names, so the catalog carries
// their declared member names. An entry outside every plane has null Planes, and
// a lens without a declared depth has MaxDepth 0 and reads to the traversal bound.
// SemReg refuses a deeper lens and an entry in a plane that the catalog does not declare.
// Only a member is in planes, only a relation has relation attributes, and only a
// native owner uses the native namespace. The page groups relations by these members.
// Planes, lenses and entries are looked up by identity, so each identity occurs once.
// The page binds a fact and a service to a resource with the subject of a member entry.
function graphEntry(entry, planes) {
  return graphClosed(entry, "entry") && graphReference(entry.Ref) && graphNative(entry.Ref.id) === (entry.Ref.owner.kind === "native") &&
    (entry.ElementKind === "relation") === isPlainRecord(entry.Relation) && (entry.Disposition !== "member" || graphMember(entry)) &&
    (entry.Planes === null || (Array.isArray(entry.Planes) && entry.Planes.every((id) => planes.some((plane) => plane.ID === id)) && graphDistinct(entry.Planes, (id) => id))) &&
    (entry.Disposition === "member") === Boolean(entry.Planes?.length);
}

// A lens follows the relations that it names, or every relation of its planes when it
// names none (TRV-3). Each named relation is a catalog relation in a plane of the lens.
function graphLens(lens, catalog) {
  const relationInLens = (ref) => graphReference(ref) && catalog.entries.some((entry) => entry.ElementKind === "relation" &&
    graphDefinitionKey(entry.Ref) === graphDefinitionKey(ref) && entry.Planes?.some((plane) => lens.Planes.includes(plane)));
  return graphText(lens.ID) && Number.isInteger(lens.MaxDepth) && lens.MaxDepth >= 0 && lens.MaxDepth <= PORTAL_GRAPH_MAX_DEPTH &&
    Array.isArray(lens.Planes) && lens.Planes.length > 0 && lens.Planes.every((id) => catalog.planes.some((plane) => plane.ID === id)) &&
    (lens.Relations === null || (graphRows(lens.Relations, relationInLens) && lens.Relations.length > 0));
}

// SemReg refuses a catalog without all its planes, and the installation tree reads every
// plane. Its packs always give relations, and a walk follows only catalog relations.
// It sets no minimum for lenses, so a catalog without one still has the other views.
function decodeGraphCatalog(catalog) {
  if (!graphText(catalog.digest) || !graphRows(catalog.planes, (plane) => graphClosed(plane, "plane")) ||
      !GRAPH_VOCABULARY.plane.ID.every((id) => catalog.planes.some((plane) => plane.ID === id)) ||
      !graphRows(catalog.entries, (entry) => graphEntry(entry, catalog.planes)) ||
      !catalog.entries.some((entry) => entry.ElementKind === "relation" && entry.Planes?.length) ||
      !graphRows(catalog.lenses, (lens) => graphLens(lens, catalog)) ||
      !graphDistinct(catalog.planes, (plane) => plane.ID) || !graphDistinct(catalog.lenses, (lens) => lens.ID) ||
      !graphDistinct(catalog.entries, (entry) => graphDefinitionKey(entry.Ref))) throw new Error("invalid element catalog");
  return {
    digest: catalog.digest,
    planes: catalog.planes.map((plane) => ({ id: plane.ID })),
    lenses: catalog.lenses.map((lens) => ({ id: lens.ID, max_depth: lens.MaxDepth || PORTAL_GRAPH_MAX_DEPTH, declared_depth: lens.MaxDepth, planes: lens.Planes, relations: lens.Relations })),
    entries: catalog.entries.map((entry) => ({ element_kind: entry.ElementKind, ref: entry.Ref, planes: entry.Planes,
      subject_dimension: entry.Fact?.Subject?.Dimension?.id, value_kind: entry.Fact?.ValueKind,
      subject_kind: entry.Service?.SubjectKind, capability_service: entry.Disposition === "member" ? entry.Capability?.Service : undefined })),
  };
}

// A native symbol is never known, and a symbol of any other namespace always is.
function graphSymbol(symbol) {
  return graphText(symbol?.namespace) && graphText(symbol.token) && symbol.known === !graphNative(symbol.namespace);
}

// A decimal has one form: its exponent lies in -18..18, its coefficient has no
// trailing zero, and zero has exponent 0.
function graphDecimal(number) {
  return graphInteger(number?.coefficient) && Number.isInteger(number.exponent10) && Math.abs(number.exponent10) <= 18 &&
    (number.coefficient === "0" ? number.exponent10 === 0 : !number.coefficient.endsWith("0"));
}

// The value kind selects the only member that carries a payload.
function graphValue(value) {
  if (!graphClosed(value, "value") || GRAPH_VOCABULARY.value.kind.some((kind) => kind !== value.kind && value[kind] !== undefined)) return false;
  const payload = value[value.kind];
  switch (value.kind) {
    case "quantity": return graphDecimal(payload?.number) && graphText(payload.unit);
    case "boolean": return typeof payload === "boolean";
    case "text": return typeof payload === "string";
    case "symbol": return graphSymbol(payload);
    case "symbols": return graphRows(payload, graphSymbol);
    case "time": return graphTimePoint(payload);
    case "records": return Array.isArray(payload);
  }
  return false;
}

function graphFactKey(key) {
  return graphText(key?.pack_id) && graphText(key.pack_version) && graphText(key.fact_id) &&
    graphRows(key.dimensions, (dimension) => graphText(dimension.id) && graphClosed(dimension.value, "dimension") && graphValue(dimension.value)) &&
    graphDistinct(key.dimensions, (dimension) => dimension.id);
}

function graphInteger(value) {
  return typeof value === "string" && /^(0|-?[1-9][0-9]*)$/.test(value);
}

function graphNanoseconds(value) {
  return graphInteger(value) && !value.startsWith("-");
}

// Generations and revisions are positive 64-bit integers.
function graphPositive(value) {
  return graphNanoseconds(value) && value !== "0" && BigInt(value) <= 0xffffffffffffffffn;
}

function graphTimePoint(point) {
  return graphInteger(point?.unix_nanoseconds) && graphText(point.clock_id) && graphNanoseconds(point.uncertainty_ns);
}

function graphMonotonicPoint(point) {
  return graphText(point?.clock_epoch_id) && graphNanoseconds(point.nanoseconds);
}

// Receipt and evaluation times are required. SemReg omits an unknown source or
// phenomenon time.
function graphTimes(times) {
  return [times?.received_at, times?.evaluated_at].every(graphTimePoint) &&
    [times.receipt_monotonic, times.evaluate_monotonic].every(graphMonotonicPoint) &&
    [times.phenomenon_at, times.source_at].every((point) => point === undefined || graphTimePoint(point));
}

// Restricted evidence is always redacted.
function graphEvidenceRows(evidence) {
  return graphRows(evidence, (row) => ["owner", "kind", "digest", "contract"].every((member) => graphText(row[member])) &&
    graphClosed(row, "evidence") && (row.access !== "restricted" || row.redaction !== "none"));
}

function graphCertified(evidence) {
  return evidence.some((row) => row.kind === "certification");
}

function graphEvidence(evidence) {
  return graphEvidenceRows(evidence) && evidence.length > 0;
}

// Each input names a candidate and every source path it depends on. The evidence
// of a derivation may be empty.
function graphDerivation(derivation) {
  return graphText(derivation?.algorithm) && graphText(derivation.version) && graphEvidenceRows(derivation.evidence) &&
    graphRows(derivation.inputs, (input) => graphText(input.candidate_id) && graphPositive(input.candidate_revision) &&
      graphRows(input.source_paths, (path) => ["binding_id", "source_id", "source_epoch_id"].every((member) => graphText(path[member])) && graphPositive(path.driver_generation)) &&
      input.source_paths.length > 0) && derivation.inputs.length > 0;
}

// The origin of a native observation names its source path. No other origin has one.
// Only a declared origin, and always, has certification evidence.
function graphOrigin(origin) {
  return graphClosed(origin, "origin") && graphText(origin.origin_id) && graphEvidence(origin.evidence) &&
    graphCertified(origin.evidence) === (origin.kind === "declared") &&
    ["source_id", "source_epoch_id", "binding_id"].every((member) => origin.kind === "native_observation" ? graphText(origin[member]) : origin[member] === undefined);
}

function graphCausal(causal) {
  return graphOrigin(causal?.origin) && graphText(causal.correlation_id) &&
    (causal.parent_correlation_id === undefined || graphText(causal.parent_correlation_id)) &&
    [causal.hop_count, causal.max_hops].every(Number.isInteger) && [causal.first_seen_at, causal.expires_at].every(graphTimePoint) &&
    Array.isArray(causal.path) && causal.path.every(graphText);
}

// SemReg derives the conflicts. Check their records and references on this fact.
function graphConflicts(fact) {
  const candidateIDs = new Set(fact.candidates.map((candidate) => candidate.candidate_id));
  return graphRows(fact.conflicts, (conflict) => graphText(conflict.conflict_id) && graphClosed(conflict, "conflict") &&
    Array.isArray(conflict.candidates) && conflict.candidates.length >= 2 &&
    new Set(conflict.candidates).size === conflict.candidates.length && conflict.candidates.every((id) => candidateIDs.has(id)) &&
    graphEvidence(conflict.evidence)) && graphDistinct(fact.conflicts, (conflict) => conflict.conflict_id);
}

// The page matches a candidate, decides whether its value is shown and prints its
// quality, provenance and evidence from these members, so a broken one would read
// as unknown, withheld or incomplete. SemReg forbids a value for these qualities
// and requires one for all others. It gives the source path whole for an observed
// candidate, a derivation for an inferred one, and neither for a declared one. A
// native origin is observed and names the binding and epoch of its candidate, a
// derived one is inferred, and a projection carries its causal context.
function graphCandidate(candidate) {
  const { origin, quality, value } = candidate;
  const path = [candidate.binding_id, candidate.source_epoch_id, candidate.driver_generation];
  const assertion = { native_observation: "observed", derived: "inferred" }[origin?.kind];
  const sourced = origin?.kind !== "declared" && quality?.assertion === "observed";
  const inferred = origin?.kind !== "declared" && quality?.assertion === "inferred";
  return graphText(candidate.candidate_id) && graphPositive(candidate.revision) && graphFactKey(candidate.key) &&
    graphClosed(quality, "quality") &&
    Array.isArray(quality.reasons) && quality.reasons.every(graphText) && graphOrigin(origin) &&
    (assertion === undefined || quality.assertion === assertion) &&
    (origin.kind !== "native_observation" || (origin.binding_id === candidate.binding_id && origin.source_epoch_id === candidate.source_epoch_id)) &&
    (candidate.causal === undefined ? origin.kind !== "projection" : graphCausal(candidate.causal)) &&
    path.every((member) => sourced ? graphText(member) : member === undefined) && (!sourced || graphPositive(candidate.driver_generation)) &&
    (inferred ? graphDerivation(candidate.derivation) : candidate.derivation === undefined) &&
    (["unsupported", "rejected"].includes(quality.qualification) || quality.availability === "withdrawn" ? value === undefined : graphValue(value)) &&
    graphTimes(candidate.times) && graphEvidence(candidate.evidence) && (origin.kind === "declared" || !graphCertified(candidate.evidence));
}

// A traversal gives only the relations that it follows, which are qualified and
// coherent (TRV-1). A lens also shows others, and in_plane, which only a lens gives,
// is false for them (LRS-2).
function graphRelation(relation, lens) {
  const current = relation.state === "qualified" && relation.coherence === "coherent";
  return graphReference(relation.definition) && graphText(relation.from) && graphText(relation.to) &&
    graphClosed(relation, "relation") && (lens ? relation.in_plane === current : current && relation.in_plane === undefined);
}

// A traversal page carries its cut members beside its rows, a lens page under cut.
// A traversal page with a cut member would name two cuts and is refused, and so
// is a traversal relation with in_plane, which only a lens gives.
// Every row belongs to a member that the cut holds, and a resource has a depth of
// 0 or more. An excluded asset stays listed as a member and gives no row; a lens
// page names it under cut.not_included, the only place where it gives omissions.
// SemReg omits empty optional lists, so an absent one is valid. A lens page carries
// the resource of every service and fact and the service of every capability. A fact
// and a service belong to the asset that holds their resource (RES-5), and a capability
// has the asset and the source path of its service. Each
// capability has its own instance, and each candidate of a fact its own identifier. A
// relation has at least one end on its page. A frontier row counts at least one
// relation that the walk did not follow. The depth limit stops a walk only at the
// requested depth, and the fan-out limit only before it (TRV-6). An entry status says
// that the walk found no root, so its page is the only one and has no rows. Any other
// page has a resource.
function decodeGraphPage(page, field, args) {
  const lens = field === "semantic_lens";
  const cut = lens ? page.cut : page;
  const optional = (value, valid) => value === undefined || graphRows(value, valid);
  const resourceID = (row) => lens ? row?.resource?.resource_id : row?.resource_id;
  const resources = new Map(Array.isArray(page.resources) ? page.resources.map((row) => [resourceID(row), row]) : []);
  const owner = (row, instance) => semanticKey([row?.asset_id, instance, row?.binding_id, row?.source_epoch_id, row?.driver_generation]);
  const owners = new Set(Array.isArray(page.services) ? page.services.map((service) => owner(service, service?.instance_id)) : []);
  const held = (row) => cut.members.some((member) => member.asset_id === row.asset_id) &&
    !cut.excluded?.includes(row.asset_id) && !cut.not_included?.some((omitted) => omitted.asset_id === row.asset_id);
  const valid = isPlainRecord(cut) && (lens ? [page.not_included, page.excluded, cut.excluded].every((misplaced) => misplaced === undefined) : page.cut === undefined) &&
    graphText(cut.cut_id) && graphClosed(cut, "cut") &&
    graphRows(cut.members, (member) => graphText(member.asset_id) && graphText(member.snapshot_id)) && graphDistinct(cut.members, (member) => member.asset_id) &&
    optional(cut.not_included, (omitted) => graphText(omitted.asset_id) && graphClosed(omitted, "omission")) &&
    (cut.excluded === undefined || (Array.isArray(cut.excluded) && cut.excluded.every((asset) => cut.members.some((member) => member.asset_id === asset)))) &&
    semanticKey(page.entry) === semanticKey(args.entry) && (!lens || page.lens === args.lens) &&
    graphRows(page.resources, (row) => held(row) &&
      Number.isInteger(row.depth) && row.depth >= 0 && graphText(resourceID(row))) &&
    optional(page.relations, (relation) => held(relation) && graphRelation(relation, lens) && (resources.has(relation.from) || resources.has(relation.to))) &&
    optional(page.services, (service) => held(service) && graphText(service.instance_id) && graphText(service.binding_id) && resources.get(service.resource)?.asset_id === service.asset_id) &&
    optional(page.capabilities, (capability) => held(capability) && graphText(capability.instance_id) && graphText(capability.binding_id) &&
      graphText(capability.service_instance) && owners.has(owner(capability, capability.service_instance)) && graphText(capability.definition?.id)) &&
    optional(page.facts, (fact) => held(fact) && resources.get(fact.subject)?.asset_id === fact.asset_id && graphFactKey(fact.key) &&
      graphRows(fact.candidates, (candidate) => graphCandidate(candidate) && semanticKey(candidate.key) === semanticKey(fact.key)) &&
      fact.candidates.length > 0 && graphDistinct(fact.candidates, (candidate) => candidate.candidate_id) && graphConflicts(fact)) &&
    optional(page.frontier, (row) => resources.has(row.resource_id) && graphClosed(row, "frontier") &&
      (row.reason === "depth_limit") === (resources.get(row.resource_id).depth === args.depth) && Number.isInteger(row.not_followed) && row.not_followed > 0) &&
    (page.entry_status === undefined ? page.resources.length > 0 : page.resources.length === 0 && page.next_page === undefined && args.page_token === undefined &&
      page.entry_status === { sites: "no_site", lens_roots: "no_lens_root" }[args.entry.kind]) && (page.next_page === undefined || graphText(page.next_page));
  if (!valid) throw new Error("invalid graph page");
  return page;
}

// The pages of one view are one walk, and one page alone cannot show a break in it.
// SemReg lists the resources by depth from the entry, without a gap and within the
// requested depth. A resource entry is the only root of its walk; sites and lens
// roots may give many. Each row occurs once, and both ends of a followed relation are
// in the walk, on any of its pages. A traversal follows only relations that the
// catalog has in the requested planes, and a lens only its own. A lens also shows
// relations of any definition that it does not follow, with in_plane false. The catalog
// also binds the rows of a lens. Its definitions name the subject dimension and value
// kind of a fact, the resource kind of a service, and the service of a capability.
function graphWalk(catalog) {
  const planesByDefinition = graphRelationPlanes(catalog);
  const facts = new Map(catalog.entries.filter((entry) => entry.element_kind === "fact")
    .map((entry) => [graphDefinitionKey(entry.ref), entry]));
  const kinds = new Map(catalog.entries.filter((entry) => entry.element_kind === "service")
    .map((entry) => [graphDefinitionKey(entry.ref), entry.subject_kind]));
  const capabilityServices = new Map(catalog.entries.filter((entry) => entry.element_kind === "capability" && entry.capability_service)
    .map((entry) => [graphDefinitionKey(entry.ref), graphDefinitionKey(entry.capability_service)]));
  const factBound = ({ definition, key, subject, candidates }) => {
    const entry = facts.get(graphPackDefinitionKey(definition));
    return entry?.subject_dimension !== undefined &&
      definition.pack.id === key.pack_id && definition.pack.version === key.pack_version && definition.id === key.fact_id &&
      key.dimensions.find((row) => row.id === entry.subject_dimension)?.value.text === subject &&
      candidates.every(({ value }) => value === undefined || value.kind === entry.value_kind);
  };
  const serviceBound = ({ definition, resource }, rows) => {
    const kind = kinds.get(graphPackDefinitionKey(definition));
    return kind === "" || (kind !== undefined && rows.find((row) => row.resource?.resource_id === resource)?.resource.kind === kind);
  };
  const resources = new Set(), rows = new Set(), followed = [];
  let reached = -1;
  const first = (list, row, ...identity) => {
    const key = semanticKey([list, row.asset_id, ...identity]);
    return !rows.has(key) && Boolean(rows.add(key));
  };
  return (page, field, args) => {
    const lens = field === "semantic_lens" ? catalog.lenses.find((row) => row.id === args.lens) : undefined;
    const services = new Map((page.services ?? []).map(({ asset_id, instance_id, definition }) =>
      [semanticKey([asset_id, instance_id]), graphPackDefinitionKey(definition)]));
    const capabilityBound = ({ asset_id, service_instance, definition }) => {
      const service = capabilityServices.get(graphPackDefinitionKey(definition));
      return service !== undefined && service === services.get(semanticKey([asset_id, service_instance]));
    };
    const follows = (definition) => lens?.relations ? lens.relations.some((ref) => graphDefinitionKey(ref) === definition)
      : planesByDefinition.get(definition)?.some((plane) => (lens ?? args).planes.includes(plane));
    const valid = page.resources.every((row) => {
      const id = lens ? row.resource.resource_id : row.resource_id;
      const next = (row.depth === reached || row.depth === reached + 1) && row.depth <= args.depth && !resources.has(id) &&
        (args.entry.kind !== "resource" || row.depth > 0 || id === args.entry.resource);
      reached = row.depth;
      resources.add(id);
      return next;
    }) && (page.relations ?? []).every((relation) => {
      const definition = graphDefinitionKey(relation.definition);
      if (!lens || relation.in_plane) followed.push(relation);
      return first("relation", relation, definition, relation.from, relation.to) &&
        ((lens && !relation.in_plane) || follows(definition));
    }) && (page.services ?? []).every((service) => first("service", service, service.instance_id) && serviceBound(service, page.resources)) &&
      (page.capabilities ?? []).every((capability) => first("capability", capability, capability.instance_id) && capabilityBound(capability)) &&
      (page.facts ?? []).every((fact) => first("fact", fact, fact.key) && factBound(fact)) &&
      (page.next_page !== undefined || followed.every((relation) => resources.has(relation.from) && resources.has(relation.to)));
    if (!valid) throw new Error("inconsistent graph walk");
    return page;
  };
}

// Each graph field is a GraphQL String that holds one canonical SemReg record.
async function readPortalGraph(endpoint, field, args, signal) {
  const input = Object.entries(args ?? {}).map(([key, value]) => `${key}:${graphArgument(value)}`).join(",");
  const query = `query PortalGraph { ${field}${input ? `(${input})` : ""} }`;
  const response = await fetch(endpoint, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ query, operationName: "PortalGraph" }), signal });
  const body = await response.json();
  const encoded = body?.data?.[field];
  if (!response.ok || body.errors || typeof encoded !== "string") throw new Error("semantic graph read failed");
  const record = JSON.parse(encoded);
  if (field === "semantic_element_catalog") return decodeGraphCatalog(record);
  // A resource list has no walk entry or depth, so the walk page rules do not apply.
  if (field !== "semantic_resources") return decodeGraphPage(record, field, args);
  if (!isPlainRecord(record)) throw new Error("semantic graph read failed");
  return record;
}

// A cut identifier digests the member snapshots, which also decide the excluded
// assets, so every page of a view repeats both. The other omissions are not part of
// the identifier and may differ between captures of one cut. A lens page token binds
// all omissions of its capture, so every page of a lens repeats them. A traversal
// token does not, so a later traversal page may come from another capture. Each
// continuation moves on through the walk, so a repeated one never ends the read. A
// view of a given cut names it on every page.
async function readPortalGraphView(read, catalog, kind, id, cut) {
  const { field, args } = portalGraphSelection(catalog, kind, id);
  const continuations = new Set();
  let result, next, snapshots;
  do {
    const page = await read(field, { ...args, page_size: PORTAL_GRAPH_PAGE_SIZE, ...(cut ? { cut_id: cut } : {}), ...(next ? { page_token: next } : {}) });
    const { cut_id: pageCut, members, excluded, not_included: omitted = [] } = page.cut ?? page;
    const pageSnapshots = semanticKey([members, excluded, kind === "lens" ? omitted : omitted.filter((row) => row.reason === "excluded")]);
    if (!pageCut || page.catalog !== catalog.digest || (cut && pageCut !== cut) || (result && pageSnapshots !== snapshots) || !Array.isArray(page.resources) || continuations.has(page.next_page)) throw new Error("inconsistent graph read");
    if (!result) result = { ...page, resources: [], relations: [], capabilities: [], services: [], facts: [], partial: false };
    result.resources.push(...page.resources);
    result.relations.push(...(page.relations ?? []));
    result.capabilities.push(...(page.capabilities ?? []));
    result.services.push(...(page.services ?? []));
    result.facts.push(...(page.facts ?? []));
    result.partial ||= graphPartial({ ...page, next_page: undefined });
    cut = pageCut;
    snapshots = pageSnapshots;
    next = page.next_page;
    continuations.add(next);
  } while (next);
  return result;
}

function renderPortalGraphNavigation(nav, catalog, select) {
  const entries = [["installation", undefined, "Installation tree"],
    ...catalog.lenses.map((lens) => ["lens", lens.id, lens.id]),
    ...catalog.planes.map((plane) => ["plane", plane.id, plane.id])];
  const buttons = entries.map(([kind, id, label]) => {
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = label;
    button.addEventListener("click", () => select(kind, id));
    return button;
  });
  nav.replaceChildren(...buttons);
}

function renderPortalGraphView(container, catalog, result, kind, id, portalCatalog, openResource, lensMembers = new Map()) {
  const make = (parent, tag, text) => {
    const node = document.createElement(tag);
    if (text) node.textContent = text;
    parent.append(node);
    return node;
  };
  const view = document.createElement("section");
  make(view, "h3", id ?? "Installation tree");
  if (result.partial) make(view, "p", "Partial — available resources and relations are shown.");
  if (result.entry_status) make(view, "p", result.entry_status);
  const resourceList = (parent, rows) => {
    const list = make(parent, "ol");
    const items = new Map();
    for (const row of rows) {
      const resourceID = kind === "lens" ? row.resource.resource_id : row.resource_id;
      const item = make(list, "li");
      items.set(resourceID, item);
      const button = make(item, "button", resourceID);
      button.type = "button";
      button.addEventListener("click", () => openResource(resourceID));
      returnItemActions(item, resourceID);
    }
    return items;
  };
  const cutMembers = result.cut?.members ?? result.members;
  const returnItemActions = (item, resourceID) => {
    const matchingCut = (action) => (kind !== "lens" || action.source.revision === result.cut.cut_id) && cutMembers?.some((member) => member.asset_id === action.source.asset_id && member.snapshot_id === action.source.snapshot_id);
    for (const action of resourceActions(portalCatalog, resourceID).filter(matchingCut)) make(item, "p", `Action: ${action.id}${action.enabled ? "" : " (unavailable)"}`);
  };
  if (kind === "lens") {
    make(view, "h4", "Resource tree");
    const items = resourceList(view, result.resources);
    make(view, "h4", "Capability tree");
    const capabilities = make(view, "ul");
    for (const [resourceID] of items) {
      // SemReg gives an instance identifier once in an asset, not once in a cut.
      const services = new Set(result.services.filter((row) => row.resource === resourceID).map((row) => semanticKey([row.asset_id, row.instance_id])));
      const owned = result.capabilities.filter((row) => services.has(semanticKey([row.asset_id, row.service_instance])));
      if (!owned.length) continue;
      const list = make(make(capabilities, "li", resourceID), "ul");
      for (const capability of owned) make(list, "li", capability.definition.id);
    }
  } else if (kind === "installation") {
    const list = make(view, "ul");
    const resources = new Map(result.resources.map((resource) => [resource.resource_id, resource]));
    const items = new Map();
    const children = new Map();
    for (const resource of result.resources) {
      // Nest displayed items using the returned depths and relations when a parent is present.
      const parent = result.relations.find((relation) => relation.to === resource.resource_id && graphRelationState(relation) === "current" &&
        resources.get(relation.from)?.depth === resource.depth - 1);
      let group = list;
      if (parent && items.has(parent.from)) {
        if (!children.has(parent.from)) children.set(parent.from, make(items.get(parent.from), "ul"));
        group = children.get(parent.from);
      }
      const item = make(group, "li");
      items.set(resource.resource_id, item);
      const button = make(item, "button", resource.resource_id);
      button.type = "button";
      button.addEventListener("click", () => openResource(resource.resource_id));
      returnItemActions(item, resource.resource_id);
    }
  } else {
    resourceList(view, result.resources);
  }
  const showRelations = (label, relations) => {
    make(view, "h4", label);
    const list = make(view, "ul");
    for (const relation of relations) {
      const row = make(list, "li", graphRelationText(relation));
      row.setAttribute("data-relation-state", graphRelationState(relation));
    }
  };
  if (kind === "resource") {
    for (const [plane, relations] of resourceRelationsByPlane(catalog, result.relations)) if (relations.length) showRelations(plane, relations);
  } else {
    showRelations("Relations", result.relations);
  }
  if (kind === "lens" && portalCatalog) {
    const resources = lensViewResources(portalCatalog, result);
    const render = (page, size) => renderSemanticCardPage(resources, page, size, (shown) => semanticContributionCards({ ...portalCatalog, resources }, [], result, shown, lensMembers));
    let part = render(0, PORTAL_SEMANTIC_PAGE_CARDS);
    // A view is refused if each of its cards exceeds the budget alone.
    const oversized = (at) => { try { return render(at, 1).unavailable; } catch { return false; } };
    if (part.unavailable && resources.every((_, at) => oversized(at))) throw new Error(PORTAL_SEMANTIC_NODE_ERROR);
    const range = part.count > 1 ? make(view, "p") : null;
    const cards = make(view, "ul");
    const show = (next) => {
      part = next;
      cards.innerHTML = part.cards;
      if (!range) return;
      range.textContent = part.label;
      previous.disabled = part.at === 0;
      following.disabled = part.at + 1 >= part.count;
    };
    const [previous, following] = range ? [["Previous Contributions", -1], ["Next Contributions", 1]].map(([text, step]) => {
      const button = make(view, "button", text);
      button.type = "button";
      button.addEventListener("click", () => {
        try { show(render(part.at + step, part.size)); } catch { range.textContent = "These contributions cannot be shown. The last valid ones are unchanged."; }
      });
      return button;
    }) : [];
    show(part);
  }
  container.replaceChildren(view);
}

const bindingFields = (descriptor, group) => descriptor.fields.filter((field) => field.group === group.id && field.service_ref?.id && field.capability_ref?.id);

// A page can name resources in groups of their own, also beside a group for
// their kind. A group that names another resource is not shown on this one. They
// share its service, so the service alone does not tell them apart. The host binds
// a group by its first field, or by its first action if it has no field, and only
// with the service and the capability of the row. The page does not hold the
// actions of a group, so a group without a field is left out beside a bound one.
// If the first field of no group binds the row, an action does, and only a group
// without a field can hold it. A later field of another group binds nothing then.
// The same holds if the row is in no lens of the groups whose first field binds.
// bound holds the groups whose first field binds, and rest those that can hold the
// action.
function resourceGroups(descriptor, resource) {
  const own = resource.resource_id, resources = catalogRecords(resource.source.snapshot?.resources);
  const kind = resources.find((row) => row.resource_id === own)?.kind;
  // The identifier of another resource is no kind and no slot.
  const contexts = [own, ...[kind, resource.service_id.split(".").at(-1)].filter((context) => !resources.some((row) => row.resource_id === context))];
  const named = descriptor.groups.filter((group) => contexts.includes(group.resource_context));
  const groups = named.length ? named : descriptor.groups;
  const fieldsOf = (group) => bindingFields(descriptor, group);
  const matches = (field) => field.service_ref.id === resource.service_id && field.capability_ref.id === resource.capability_id &&
    field.service_ref.pack?.id === resource.domain && field.capability_ref.pack?.id === resource.domain;
  const bound = groups.filter((group) => fieldsOf(group).slice(0, 1).some(matches));
  const bare = groups.filter((group) => !fieldsOf(group).length);
  return { bound, rest: bound.length || bare.length ? bare : groups.filter((group) => fieldsOf(group).some(matches)) };
}

// lensMembers holds the members of each lens that was read. A lens that has none
// was not read or could not be read. It proves neither that the row is in it nor
// that the row is outside it, unless the row itself decides its lenses.
// The catalog does not state which group holds an action. controls holds the groups
// without a field that can hold one and that may not be bound: beside a group whose
// first field binds, or when there are several of them.
function admittedGroups(descriptor, resource, lensMembers) {
  const member = lensMemberKey(resource.source.asset_id, resource.resource_id);
  const { bound, rest } = resourceGroups(descriptor, resource);
  const undecided = undecidedRowLenses(descriptor, resource);
  const admits = (group) => {
    const lenses = groupLenses(descriptor, group);
    return !lenses.length || lenses.some((lens) => !undecided.includes(lens) || lensMembers.get(lens)?.has(member));
  };
  const admitted = bound.filter(admits);
  const unread = (group) => groupLenses(descriptor, group).some((lens) => undecided.includes(lens) && !lensMembers.get(lens));
  const possible = rest.filter((group) => admits(group) || unread(group));
  if (admitted.length) return { groups: admitted, controls: possible };
  if (bound.some(unread)) return { groups: [], controls: [] };
  if (possible.length > 1 && possible.every((group) => !bindingFields(descriptor, group).length)) return { groups: [], controls: possible };
  return { groups: rest.filter(admits), controls: [] };
}

function groupLenses(descriptor, group) {
  return [...new Set(descriptor.views.filter((view) => view.group === group.id && view.slot === "lens" && view.lens).map((view) => view.lens))].sort();
}

// The host admits a row when one of its groups admits it, and a group that names
// lenses admits only their members. The row alone proves the membership when all
// its groups name the same lenses. This gives the lenses of any other row.
function undecidedRowLenses(descriptor, resource) {
  const { bound, rest } = resourceGroups(descriptor, resource);
  const lenses = [...bound, ...rest].map((group) => groupLenses(descriptor, group));
  return new Set(lenses.map(semanticKey)).size > 1 ? lenses.flat() : [];
}

function undecidedLenses(catalog, resources) {
  const descriptors = new Map((catalog.descriptors ?? []).map((descriptor) => [catalogContributionKey(descriptor), descriptor]));
  const undecided = new Set();
  for (const resource of resources) {
    const descriptor = descriptors.get(catalogContributionKey(resource));
    if (![descriptor?.groups, descriptor?.fields, descriptor?.views].every(Array.isArray)) continue;
    for (const lens of undecidedRowLenses(descriptor, resource)) undecided.add(lens);
  }
  return undecided;
}

const lensMemberKey = (asset, resource) => semanticKey([asset, resource]);

// Reads the members of a lens the way the host does for its rows, at the cut of
// the rows: from the lens roots along the outgoing relations.
async function readLensMembers(endpoint, catalog, id, cut, signal) {
  const lens = catalog.lenses.find((row) => row.id === id);
  if (!lens) throw new Error("unknown catalog lens");
  const members = new Set(), tokens = new Set();
  let next;
  do {
    const page = await readPortalGraph(endpoint, "semantic_lens", { lens: id, entry: { kind: "lens_roots", lens: id }, direction: "outgoing",
      depth: lens.declared_depth, page_size: PORTAL_GRAPH_PAGE_SIZE, cut_id: cut, ...(next ? { page_token: next } : {}) }, signal);
    if (page.cut.cut_id !== cut || page.catalog !== catalog.digest || tokens.has(page.next_page)) throw new Error("inconsistent lens read");
    for (const row of page.resources) members.add(lensMemberKey(row.asset_id, row.resource.resource_id));
    next = page.next_page;
    tokens.add(next);
  } while (next);
  return members;
}

// Reads the members of the lenses that the rows leave undecided, at the one cut of
// the rows of a catalog. A lens that cannot be read is left out and does not
// withhold the others. complete refuses the read of all in its place.
async function readUndecidedMembers(endpoint, catalog, lenses, resources, signal, complete = false) {
  const lensMembers = new Map();
  for (const lens of lenses) {
    try {
      lensMembers.set(lens, await readLensMembers(endpoint, catalog, lens, resources[0].source.revision, signal));
    } catch (error) {
      if (complete || signal.aborted) throw error;
    }
  }
  return lensMembers;
}

// The cut of the rows of a catalog, which the host reads from one capture.
const portalCatalogCut = (portalCatalog) => portalCatalog.resources[0]?.source.revision;

async function readPortalCatalog(endpoint, signal) {
  if (!semanticEndpoint(endpoint)) throw new Error("portal catalog unavailable");
  const response = await fetch(endpoint, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ operationName: "PortalCatalogV1", variables: {} }), signal });
  const payload = await response.json();
  const catalog = payload?.data?.portalCatalogV1;
  if (!response.ok || Array.isArray(payload?.errors) || !validatePortalCatalog(catalog)) throw new Error("invalid portal catalog");
  return catalog;
}

// Gives the lens view and the catalog of one cut. A publication on any asset can
// change what the lens reaches and which groups it admits, also when the snapshot of
// a row stays the same. A page can be withdrawn without a new cut, so an equal cut
// does not prove that the admitted catalog still holds. This always reads the catalog
// again, and then the lens at the cut of the catalog if that is another one. Without a
// catalog of the cut, the view has none. A Portal without an admitted catalog reads none.
async function readLensContributions(readView, admitted, endpoint, signal) {
  const result = await readView();
  if (!admitted) return { result };
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const portalCatalog = await readPortalCatalog(endpoint, signal), cut = portalCatalogCut(portalCatalog);
      return { result: !cut || cut === result.cut.cut_id ? result : await readView(cut), portalCatalog };
    } catch (error) {
      if (signal.aborted) throw error;
    }
  }
  return { result, withheld: true };
}

// The rows of the catalog that a lens view shows: those of the resources and the
// snapshots that the view holds, at the cut of the view.
function lensViewResources(portalCatalog, result) {
  const members = new Map(result.resources.map((row) => [row.resource.resource_id, row.asset_id]));
  return portalCatalog.resources.filter((resource) => resource.source.revision === result.cut.cut_id &&
    members.get(resource.resource_id) === resource.source.asset_id &&
    result.cut.members.some((member) => member.asset_id === resource.source.asset_id && member.snapshot_id === resource.source.snapshot_id));
}

// The cards are shown in parts, so that the node budget of one part does not
// depend on the number of devices.
function semanticCardPage(resources, page, size) {
  const count = Math.max(1, Math.ceil(resources.length / size));
  const at = Math.min(Math.max(0, page), count - 1), start = at * size;
  const shown = resources.slice(start, start + size);
  return { at, count, size, shown, label: `Contributions ${start + 1}-${start + shown.length} of ${resources.length}.` };
}

// Renders one part. A part that exceeds the node budget is halved and keeps its
// first card, down to one card. A notice takes the place of a card that exceeds the
// budget alone, so that the others stay in reach. If there is no other, or for any
// other error, the part is refused.
function renderSemanticCardPage(resources, page, size, render) {
  const part = semanticCardPage(resources, page, size);
  try {
    return { ...part, cards: render(part.shown) };
  } catch (error) {
    if (error?.message !== PORTAL_SEMANTIC_NODE_ERROR || (size <= 1 && part.count < 2)) throw error;
    if (size > 1) return renderSemanticCardPage(resources, part.at * 2, size / 2, render);
    return { ...part, unavailable: true, cards: `<li>${escapeHtml(`The contribution of ${part.shown[0].resource_id} is unavailable. Its card exceeds the display limit.`)}</li>` };
  }
}

// The cards of a lens view show each resource with its own source, because the
// report in a source accounts for that resource. The other cards show the shared
// read of the assets. shown are the resources of the page; the other rows of the
// catalog still count as siblings. lensMembers holds the members of the lenses
// that were read for the groups.
function semanticContributionCards(catalog, assets, lensResult, shown = catalog.resources, lensMembers = new Map()) {
  if (!Array.isArray(catalog.descriptors)) throw new Error("invalid descriptors");
  const descriptors = new Map();
  for (const descriptor of catalog.descriptors) {
    const key = catalogContributionKey(descriptor);
    if (descriptors.has(key) || descriptor.descriptor_version !== "helianthus.gateway.portal-descriptor/v1" ||
        !catalog.contributions.some((row) => catalogContributionKey(row) === key && row.digest === descriptor.digest) ||
        ![descriptor.groups, descriptor.fields, descriptor.views, descriptor.diagnostics].every(Array.isArray)) throw new Error("invalid descriptor identity");
    descriptors.set(key, descriptor);
  }
  const byAsset = new Map(assets.map((asset) => [asset.asset_id, asset]));
  const fieldsByResource = new Map();
  for (const field of catalog.fields ?? []) {
    if (!fieldsByResource.has(field.resource_id)) fieldsByResource.set(field.resource_id, new Map());
    fieldsByResource.get(field.resource_id).set(field.id, field);
  }
  const order = (a, b) => a.order - b.order || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
  const cards = [];
  let nodes = 0;
  const reserveNodes = (count) => {
    nodes += count;
    if (nodes > PORTAL_SEMANTIC_MAX_NODES) throw new Error(PORTAL_SEMANTIC_NODE_ERROR);
  };
  for (const resource of shown) {
    const descriptor = descriptors.get(catalogContributionKey(resource));
    if (!descriptor) throw new Error("missing admitted descriptor");
    const asset = lensResult ? resource.source : byAsset.get(resource.source.asset_id);
    const inScope = resourceFactScope(resource, resourcePeers(catalog, resource));
    const identity = `${descriptor.driver_id}/${descriptor.manifest_id}@${descriptor.manifest_version}`;
    // Plan the entire expansion before formatting values or constructing HTML.
    reserveNodes(3); // Card, heading and heading text.
    const rows = [];
    const addRow = (render) => {
      reserveNodes(2); // Paragraph and text, including empty rows conservatively.
      rows.push(render);
    };
    if (asset.unavailable_reason) addRow(() => `unavailable: ${asset.unavailable_reason}`);
    else {
      const { groups, controls } = admittedGroups(descriptor, resource, lensMembers);
      const viewsOf = (rows) => rows.sort(order).flatMap((group) => descriptor.views.filter((view) => view.group === group.id).sort(order))
        // A view without a lens of its own is shown in the lens of the report.
        .filter((view) => !lensResult || (view.slot === "lens" && (view.lens || resource.source.projection.manifest?.lens) === lensResult.lens));
      const views = viewsOf(groups);
      for (const view of views) {
        if (!["summary", "field_table", "relationship_graph", "state_strip", "timeline", "evidence_table", "session_controls"].includes(view.renderer)) {
          addRow(() => "unsupported contribution view");
          continue;
        }
        if (view.field_ids.length && !descriptor.fields.some((field) => field.group === view.group && view.field_ids.includes(field.id))) continue;
        addRow(() => view.label?.default || view.id);
        for (const row of contributionRendererRows(view.renderer, resource, catalog, asset, lensResult)) addRow(() => row);
        for (const field of descriptor.fields.filter((field) => field.group === view.group && view.field_ids.includes(field.id) &&
          field.ref.pack.id === resource.domain && field.service_ref?.pack.id === resource.domain &&
          field.capability_ref?.pack.id === resource.domain && field.service_ref.id === resource.service_id &&
          field.capability_ref.id === resource.capability_id).sort(order)) {
          const prefix = field.label?.default || field.id;
          const scopedFacts = lensResult ? lensResult.facts.filter((fact) => fact.subject === resource.resource_id) :
            asset.snapshot.facts.filter((fact) => inScope(fact.key));
          const facts = scopedFacts.filter((fact) => fact.key.pack_id === field.ref.pack.id && fact.key.pack_version === field.ref.pack.version && fact.key.fact_id === field.ref.id);
          if (!facts.length) {
            addRow(() => `${prefix}: unknown`);
            const dispositions = asset.projection.dispositions.filter((entry) => entry.kind === "fact" && entry.item_id === field.ref.id &&
              (!entry.source_keys.length || entry.source_keys.some((key) => key.pack_id === field.ref.pack.id && key.pack_version === field.ref.pack.version && key.fact_id === field.ref.id && inScope(key))));
            for (const disposition of dispositions) addRow(() => `Projection: ${disposition.outcome}; reason=${disposition.reason || "none"}; loss=${semanticKey(disposition.loss)}`);
            if (!dispositions.length) addRow(() => "Projection: unknown");
          }
          for (const fact of facts) {
            const key = semanticKey(fact.key);
            const selections = asset.selections.filter((selection) => semanticKey(selection.key) === key);
            const candidates = fact.candidates.filter((candidate) => candidate.binding_id === resource.source.binding_id &&
              candidate.source_epoch_id === resource.source.source_epoch && candidate.driver_generation === resource.source.driver_generation);
            const distinctPolicies = new Set(selections.map((selection) => semanticKey([selection.policy_id, selection.policy_version]))).size === selections.length;
            // Distinct policies may agree on one candidate; disagreement stays withheld.
            const selected = selections.length ? candidates.filter((candidate) => selections.every((selection) =>
              candidate.candidate_id === selection.selected_candidate && candidate.revision === selection.candidate_revision)) : candidates;
            const candidate = distinctPolicies && selected.length === 1 && semanticKey(selected[0].key) === key ? selected[0] : null;
            const evaluation = candidate && asset.evaluation.facts.find((entry) => entry.candidate_id === candidate.candidate_id && entry.candidate_revision === candidate.revision);
            // The report of a row can name its items for its own target.
            let dispositions = asset.projection.dispositions.filter((entry) => entry.kind === "fact" && (lensResult || entry.item_id === field.ref.id) && entry.source_keys.some((source) => semanticKey(source) === key));
            // A fact-level projection may be exact because of an eligible sibling;
            // a presentation selection cannot promote its own audit-only candidate.
            const eligible = candidate?.quality?.qualification === "qualified" && candidate.quality.promotion === "promoted" && ["good", "suspect"].includes(candidate.quality.validity);
            const usable = eligible && evaluation && ["available", "degraded"].includes(evaluation.effective_availability) && ["fresh", "stale"].includes(evaluation.freshness);
            const mapped = () => dispositions.length === 1 && ["exact", "transformed"].includes(dispositions[0].outcome);
            if (!lensResult && usable && !mapped() && !factWithheldByItself(fact) &&
                asset.projection.dispositions.some((entry) => entry.kind === "fact" && entry.item_id === field.ref.id && entry.source_keys.some((source) => !inScope(source)))) {
              const own = rowFactDispositions(resource, fact.key);
              if (own.length) dispositions = own;
            }
            // The report of a row states the mapping and not the state of the fact, so
            // an exact mapping releases no fact that is withheld for a cause of its own.
            const readable = usable && mapped() && !factWithheldByItself(fact, selections);
            addRow(() => `${prefix}: ${readable ? formatContributionValue(candidate?.value, field.quantity_kind) : "withheld"}; key=${key}; freshness=${evaluation?.freshness || "unknown"}; availability=${evaluation?.effective_availability || "unknown"}${evaluation?.freshness === "stale" ? "; historical" : ""}`);
            if (candidate) {
              addRow(() => `Quality: ${semanticKey(candidate.quality)}; candidate=${candidate.candidate_id}; revision=${candidate.revision}`);
              const { binding_id, source_epoch_id, driver_generation, origin, causal, times, derivation } = candidate;
              addRow(() => `Provenance: ${semanticKey({ binding_id, source_epoch_id, driver_generation, origin, causal, times, derivation })}`);
              addRow(() => `Evidence: ${semanticKey(candidate.evidence || [])}`);
            }
            addRow(() => `Conflicts: ${semanticKey(fact.conflicts || [])}`);
            for (const disposition of dispositions) addRow(() => `Projection: ${disposition.outcome}; reason=${disposition.reason || "none"}; loss=${semanticKey(disposition.loss)}`);
            if (!dispositions.length) addRow(() => "Projection: unknown");
          }
        }
        for (const diagnostic of [...descriptor.diagnostics].filter((row) => view.diagnostic_ids.includes(row.id)).sort(order)) addRow(() => `Diagnostic: ${diagnostic.label.default}; kind=${diagnostic.kind}; member=${diagnostic.member_id}`);
      }
      // The card names no group that may not be bound, and lists the actions of the
      // row once.
      const showsControls = (rows) => rows.some((view) => view.renderer === "session_controls");
      if (!showsControls(views) && showsControls(viewsOf(controls))) {
        for (const row of contributionRendererRows("session_controls", resource, catalog, asset, lensResult)) addRow(() => row);
      }
      if (scopedRetained(asset.snapshot, resourceRetainedScope(resource, pastResourcePeers(catalog, resource))).record.retained_observations.length) addRow(() => "Retained observations are historical; inspect the native evidence and catalog details.");
    }
    cards.push({ identity, resourceID: resource.resource_id, rows });
  }
  // Bound the complete UTF-8 HTML, including escaping, before allocating each
  // escaped row. Stop formatting immediately on overflow; never publish a prefix.
  const html = [], encoder = new TextEncoder();
  let bytes = 0;
  const append = (value, escape = false) => {
    const text = String(value);
    if (text.length > PORTAL_SEMANTIC_MAX_BYTES - bytes) throw new Error("semantic render byte budget exceeded");
    let size = encoder.encode(text).byteLength;
    if (escape) {
      const expansion = { "&": 4, "<": 3, ">": 3, '"': 5, "'": 4 };
      for (const [character] of text.matchAll(/[&<>"']/g)) size += expansion[character];
    }
    bytes += size;
    if (bytes > PORTAL_SEMANTIC_MAX_BYTES) throw new Error("semantic render byte budget exceeded");
    html.push(escape ? escapeHtml(text) : text);
  };
  for (const { identity, resourceID, rows } of cards) {
    append('<li class="portal-catalog-resource"><strong>');
    append(`${identity} — ${resourceID}`, true);
    append("</strong>");
    for (const render of rows) {
      append("<p>");
      append(render(), true);
      append("</p>");
    }
    append("</li>");
  }
  return html.join("") || "<li>No admitted semantic contributions.</li>";
}

function formatInteger(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) {
    return "n/a";
  }
  return String(Math.round(number));
}

function formatSeriesYearly(values, digits = 2) {
  if (!Array.isArray(values) || values.length === 0) {
    return "n/a";
  }
  return values.map((value) => formatFixed(value, digits)).join(", ");
}

function formatEnergyMeta(meta) {
  if (!meta || typeof meta !== "object") {
    return "state=n/a source=n/a";
  }
  const state = String(meta.freshness_state || "never_seen");
  const source = String(meta.provenance || "none");
  const age = Number(meta.age_seconds);
  const ageLabel = Number.isFinite(age) ? ` age=${formatFixed(age, 0)}s` : "";
  const stale = meta.stale === true ? " stale=yes" : " stale=no";
  return `state=${state} source=${source}${ageLabel}${stale}`;
}

function formatAddress(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) {
    return "0x??";
  }
  return `0x${number.toString(16).padStart(2, "0")}`;
}

function formatAdapterByte(value) {
  return `0x${Number(value).toString(16).padStart(2, "0")}`;
}

function isValidHex(str, maxNibbles) {
  if (!str || str.length === 0 || str.length > maxNibbles) return false;
  return /^[0-9a-fA-F]+$/.test(str);
}

function explorerDecode(raw_hex, rawLen, type) {
  if (!raw_hex || rawLen === 0) return "";
  if (raw_hex.length % 2 !== 0) return raw_hex;
  const bytes = new Uint8Array(raw_hex.match(/.{1,2}/g).map((b) => parseInt(b, 16)));
  const view = new DataView(bytes.buffer);
  try {
    switch (type) {
      case "exp":
        return rawLen >= 4 ? view.getFloat32(0, true).toFixed(4) : "n/a (<4B)";
      case "ulg":
        return rawLen >= 4 ? String(view.getUint32(0, true)) : "n/a (<4B)";
      case "uin":
        return rawLen >= 2 ? String(view.getUint16(0, true)) : "n/a (<2B)";
      case "sin":
        return rawLen >= 2 ? String(view.getInt16(0, true)) : "n/a (<2B)";
      case "uch":
        return rawLen >= 1 ? String(view.getUint8(0)) : "n/a";
      case "sch":
        return rawLen >= 1 ? String(view.getInt8(0)) : "n/a";
      case "str": {
        const decoder = new TextDecoder("utf-8", { fatal: false });
        const text = decoder.decode(bytes);
        return text.replace(/\0.*$/, "");
      }
      case "hex":
      default:
        return raw_hex;
    }
  } catch {
    return raw_hex;
  }
}

const vaillantB503LiveSessionPollIntervalMs = 5000;
const vaillantB503SessionStatusTimeoutMs = 5000;
const vaillantB503CapabilityTimeoutMs = 5000;
// Deferred cleanup has a separate, read-only status loop.  It deliberately
// outlives the visible Live-Monitor tab because navigation can occur while the
// gateway is refreshing an owned session.  The loop has a finite failure
// budget and attempts at most one cleanup write for its captured pair.
const vaillantB503DeferredCleanupStatusPollIntervalMs = 5000;
const vaillantB503DeferredCleanupMaxStatusFailures = 3;
const vaillantB503DeferredCleanupMaxStatusAttempts = 12;

// The pairing operations that the page itself offers.
const PAIRING_OPERATIONS = new Set([
  "open_pairing_window", "close_pairing_window", "select", "connect", "connect_with_pin", "confirm", "cancel",
  "retry_trusted", "untrust", "status", "partners",
]);

function pairingFailure(message) {
  const error = new Error(message);
  error.pairingTerminal = true;
  return error;
}

class PortalShell extends HTMLElement {
  connectedCallback() {
    const lifecycleToken = this.beginBootstrapLifecycle();
    const lifecycleAbort = this.bootstrapLifecycleAbort;
    this.render();
    setTheme(loadTheme());
    this.bindEvents();
	// A disconnect only pauses a locally scheduled read.  If a token-bound
	// cleanup was already deferred, resume its bounded status check when this
	// same component is attached again; never discard the server-owned session
	// merely because the Portal surface was temporarily absent.
	this._startVaillantB503DeferredCleanupStatusPolling();
    void this.loadStatus(lifecycleToken, lifecycleAbort);
  }

  disconnectedCallback() {
    this._configAbort?.abort();
    this._configRequest = (this._configRequest || 0) + 1;
    this._configBusy = false;
    this.endBootstrapLifecycle();
	this._invalidateVaillantB503CapabilityRequests();
	this._stopVaillantB503LiveMonitorSessionPolling();
	this._stopVaillantB503DeferredCleanupStatusPolling();
	this.clearPairingVisibilityAuthority();
	this.clearPairingTopologyTree();
	this.clearPairingPendingMutation();
	if (this._pairingVisibilityHandler && typeof document.removeEventListener === "function") {
	  document.removeEventListener("visibilitychange", this._pairingVisibilityHandler);
	  this._pairingVisibilityHandler = undefined;
	}
    if (this.streamSource) {
      this.streamSource.close();
      this.streamSource = undefined;
    }
    if (this.timelineInterval) {
      clearInterval(this.timelineInterval);
      this.timelineInterval = undefined;
    }
    if (this.timelineTimer) {
      clearTimeout(this.timelineTimer);
      this.timelineTimer = undefined;
    }
    if (this.adapterInfoInterval) {
      clearInterval(this.adapterInfoInterval);
      this.adapterInfoInterval = undefined;
    }
    if (this.provenanceInterval) {
      clearInterval(this.provenanceInterval);
      this.provenanceInterval = undefined;
    }
    if (this.provenanceTimer) {
      clearTimeout(this.provenanceTimer);
      this.provenanceTimer = undefined;
    }
    if (this.snapshotInterval) {
      clearInterval(this.snapshotInterval);
      this.snapshotInterval = undefined;
    }
    if (this.busObservabilityInterval) {
      clearInterval(this.busObservabilityInterval);
      this.busObservabilityInterval = undefined;
    }
    if (this.pvInterval) {
      clearInterval(this.pvInterval);
      this.pvInterval = undefined;
    }
    if (this.driverPagesInterval) {
      clearInterval(this.driverPagesInterval);
      this.driverPagesInterval = undefined;
    }
    this.stopExplorerFollow();
  }

  beginBootstrapLifecycle() {
    this._portalRead = undefined;
    if (this.bootstrapLifecycleAbort) {
      this.bootstrapLifecycleAbort.abort();
    }
    this.bootstrapLifecycleAbort = new AbortController();
    this.bootstrapLifecycleToken = (this.bootstrapLifecycleToken || 0) + 1;
    return this.bootstrapLifecycleToken;
  }

  endBootstrapLifecycle() {
    if (this.bootstrapLifecycleAbort) {
      this.bootstrapLifecycleAbort.abort();
      this.bootstrapLifecycleAbort = undefined;
    }
    this.bootstrapLifecycleToken = (this.bootstrapLifecycleToken || 0) + 1;
    this.clearAdapterInfoInterval();
  }

  isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort) {
    return (
      this.isConnected &&
      this.bootstrapLifecycleToken === lifecycleToken &&
      this.bootstrapLifecycleAbort === lifecycleAbort &&
      !lifecycleAbort?.signal?.aborted
    );
  }

  clearAdapterInfoInterval() {
    if (this.adapterInfoInterval) {
      clearInterval(this.adapterInfoInterval);
      this.adapterInfoInterval = undefined;
    }
  }

  armAdapterInfoInterval(lifecycleToken, lifecycleAbort) {
    if (!this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort)) {
      this.clearAdapterInfoInterval();
      return;
    }
    this.clearAdapterInfoInterval();
    this.adapterInfoInterval = setInterval(() => {
      if (!this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort)) {
        this.clearAdapterInfoInterval();
        return;
      }
      void this.refreshAdapterInfo();
    }, 30000);
  }

  bindEvents() {
    this.renderConfiguration();
    this.querySelector('[data-role="config-form"]')?.addEventListener("submit", (event) => {
      event.preventDefault();
      void this.requestConfiguration(true);
    });
    this.querySelector('[data-role="config-reload"]')?.addEventListener("click", () => {
      void this.requestConfiguration(false);
    });
    this.querySelector('[data-role="semantic-refresh"]')?.addEventListener("click", () => {
      const list = this.querySelector('[data-role="semantic-list"]');
      if (list) void this.loadSemanticPreview(list);
    });
    for (const [role, step] of [["semantic-previous", -1], ["semantic-next", 1]]) this.querySelector(`[data-role="${role}"]`)?.addEventListener("click", () => {
      const list = this.querySelector('[data-role="semantic-list"]');
      if (list) void this.loadSemanticPreview(list, undefined, undefined, (this._semanticPage ?? 0) + step);
    });
    const toggle = this.querySelector('[data-role="theme-toggle"]');
    const search = this.querySelector('[data-role="search-input"]');
    const correlation = this.querySelector('[data-role="timeline-correlation"]');
    const provenanceCorrelation = this.querySelector('[data-role="provenance-correlation"]');
    const captureButton = this.querySelector('[data-role="snapshot-capture"]');
    const retentionButton = this.querySelector('[data-role="snapshot-retention-apply"]');
    const diffButton = this.querySelector('[data-role="snapshot-diff-run"]');
    const sessionSave = this.querySelector('[data-role="session-save"]');
    const sessionLoad = this.querySelector('[data-role="session-load"]');
    const issueDraftButton = this.querySelector('[data-role="issue-draft-run"]');
    const issueExportButton = this.querySelector('[data-role="issue-export-run"]');
    const projectionDeviceSelect = this.querySelector('[data-role="projection-device-select"]');
    const portalCatalogRefresh = this.querySelector('[data-role="portal-catalog-refresh"]');
    this.querySelector('[data-role="semantic-graph-refresh"]')?.addEventListener("click", () => void this.refreshSemanticGraph());
    if (toggle) {
      toggle.addEventListener("click", () => {
        const current = loadTheme();
        setTheme(current === "dark" ? "light" : "dark");
      });
    }
    if (search) {
      search.addEventListener("input", () => {
        this.scheduleSearch(search.value);
      });
    }
    if (correlation) {
      correlation.addEventListener("input", () => {
        this.scheduleTimelineRefresh();
      });
    }
    if (provenanceCorrelation) {
      provenanceCorrelation.addEventListener("input", () => {
        this.scheduleProvenanceRefresh();
      });
    }
    if (captureButton) {
      captureButton.addEventListener("click", () => {
        this.captureSnapshot();
      });
    }
    if (retentionButton) {
      retentionButton.addEventListener("click", () => {
        this.updateSnapshotRetention();
      });
    }
    if (diffButton) {
      diffButton.addEventListener("click", () => {
        this.runSnapshotDiff();
      });
    }
    if (sessionSave) {
      sessionSave.addEventListener("click", () => {
        this.saveSession();
      });
    }
    if (sessionLoad) {
      sessionLoad.addEventListener("click", () => {
        this.loadSession();
      });
    }
    if (issueDraftButton) {
      issueDraftButton.addEventListener("click", () => {
        this.generateIssueDraft();
      });
    }
    if (issueExportButton) {
      issueExportButton.addEventListener("click", () => {
        this.generateIssueExport();
      });
    }
    if (projectionDeviceSelect) {
      projectionDeviceSelect.addEventListener("change", () => {
        this.loadAllProjectionPlanes();
      });
    }
    if (portalCatalogRefresh) {
      portalCatalogRefresh.addEventListener("click", () => {
        void this.refreshPortalCatalog();
      });
    }
    this.querySelectorAll("[data-nav-target]").forEach((button) => {
      button.addEventListener("click", () => {
        const targetID = button.getAttribute("data-nav-target");
        if (!targetID) {
          return;
        }
        this.activateSection(targetID);
      });
    });
    this.bindExplorerEvents();
    this.bindL7CatalogEvents();
    this.bindVaillantB503Events();
	this.bindPairingEvents();
  }

  async refreshPV() {
    const output = this.querySelector('[data-role="pv-current"]');
    if (!output || !this._capabilitySemanticPV) return;
    try {
      const response = await fetch("api/v1/semantic/pv/current");
      output.textContent = response.ok ? JSON.stringify(await response.json(), null, 2) : `PV unavailable (${response.status})`;
    } catch {
      output.textContent = "PV unavailable";
    }
  }

  applyPVCapabilityState(capabilities) {
    const cap = capabilities || {};
    this._capabilitySemanticPV = Boolean(cap.semantic_pv);
    const pvPanel = this.querySelector('[data-role="pv-panel"]');
    if (pvPanel) pvPanel.hidden = !this._capabilitySemanticPV;
    if (!this._capabilitySemanticPV && this.pvInterval) {
      clearInterval(this.pvInterval);
      this.pvInterval = undefined;
    }
  }

  // bindL7CatalogEvents wires the L7 Standard Catalog section (M5_PORTAL)
  // to the four consumer methods (refreshL7Services / refreshL7Commands /
  // refreshL7Command / submitL7Decode). Without this wiring the methods
  // are dead code — render() emits the section markup but no handler
  // invokes the fetches (Codex P1 finding on PR #507).
  //
  // XSS hardening contract: the decode submit path reads user input from
  // the pb/sb/direction/frame_type/payload_hex inputs and delegates to
  // submitL7Decode, which renders the response via textContent only on
  // the [data-role="l7-decode-output"] element. Do NOT add any innerHTML
  // sink on that element in this handler.
  bindL7CatalogEvents() {
    const refreshServices = this.querySelector('[data-role="l7-refresh-services"]');
    const refreshCommands = this.querySelector('[data-role="l7-refresh-commands"]');
    const refreshCommand = this.querySelector('[data-role="l7-refresh-command"]');
    const decodeSubmit = this.querySelector('[data-role="l7-decode-submit"]');
    if (refreshServices) {
      refreshServices.addEventListener("click", () => {
        this.refreshL7Services();
      });
    }
    if (refreshCommands) {
      refreshCommands.addEventListener("click", () => {
        const pbInput = this.querySelector('[data-role="l7-pb-filter"]');
        const pbErrEl = this.querySelector('[data-role="l7-commands-pb-error"]');
        const pbRaw = pbInput && typeof pbInput.value === "string" ? pbInput.value.trim() : "";
        // Clear any previous inline error.
        if (pbErrEl) {
          pbErrEl.textContent = "";
          if (pbErrEl.style) pbErrEl.style.display = "none";
        }
        if (pbRaw === "") {
          // Unfiltered list.
          this.refreshL7Commands();
          return;
        }
        const pb = parsePBFilterValue(pbRaw);
        if (pb === null) {
          // Fail closed: surface inline error via textContent, do NOT
          // call refreshL7Commands so the list isn't silently unfiltered.
          if (pbErrEl) {
            pbErrEl.textContent = `Invalid PB: ${pbRaw} (expected 0..255 decimal or 0xNN hex, e.g. 5 or 0x05)`;
            if (pbErrEl.style) pbErrEl.style.display = "";
          }
          return;
        }
        this.refreshL7Commands(pb);
      });
    }
    if (refreshCommand) {
      refreshCommand.addEventListener("click", () => {
        const idInput = this.querySelector('[data-role="l7-command-id"]');
        const id = idInput && typeof idInput.value === "string" ? idInput.value.trim() : "";
        this.refreshL7Command(id);
      });
    }
    if (decodeSubmit) {
      decodeSubmit.addEventListener("click", () => {
        const pbInput = this.querySelector('[data-role="l7-decode-pb"]');
        const sbInput = this.querySelector('[data-role="l7-decode-sb"]');
        const dirInput = this.querySelector('[data-role="l7-decode-direction"]');
        const frameInput = this.querySelector('[data-role="l7-decode-frame-type"]');
        const payloadInput = this.querySelector('[data-role="l7-decode-payload"]');
        const errEl = this.querySelector('[data-role="l7-decode-error"]');
        const read = (el) => (el && typeof el.value === "string" ? el.value : "");
        const direction = read(dirInput);
        const frame_type = read(frameInput);
        // Clear previous inline error.
        if (errEl) {
          errEl.textContent = "";
          if (errEl.style) errEl.style.display = "none";
        }
        // Known-value fallback: if the form were ever fed unknown values
        // (e.g., via URL hash, injected option, test fixture), fail closed
        // and surface an inline error. Do NOT send unknown values to the
        // backend, which would always return UNKNOWN_COMMAND.
        if (!L7_DECODE_DIRECTIONS.has(direction)) {
          if (errEl) {
            errEl.textContent = `Invalid direction: ${direction || "(empty)"} (expected one of: ${Array.from(L7_DECODE_DIRECTIONS).join(", ")})`;
            if (errEl.style) errEl.style.display = "";
          }
          return;
        }
        if (!L7_DECODE_FRAME_TYPES.has(frame_type)) {
          if (errEl) {
            errEl.textContent = `Invalid frame_type: ${frame_type || "(empty)"} (expected one of: ${Array.from(L7_DECODE_FRAME_TYPES).join(", ")})`;
            if (errEl.style) errEl.style.display = "";
          }
          return;
        }
        // pb/sb are forwarded verbatim (raw tokens: decimal or 0xNN hex).
        // Validate shape locally so obviously-malformed input fails closed
        // instead of round-tripping to the backend for an UNKNOWN_COMMAND.
        // Empty pb/sb is permitted — the backend returns the catalog default.
        const pbRaw = read(pbInput).trim();
        const sbRaw = read(sbInput).trim();
        if (pbRaw !== "" && parsePBFilterValue(pbRaw) === null) {
          if (errEl) {
            errEl.textContent = `Invalid PB: ${pbRaw} (expected 0..255 decimal or 0xNN hex, e.g. 5 or 0x05)`;
            if (errEl.style) errEl.style.display = "";
          }
          return;
        }
        if (sbRaw !== "" && parsePBFilterValue(sbRaw) === null) {
          if (errEl) {
            errEl.textContent = `Invalid SB: ${sbRaw} (expected 0..255 decimal or 0xNN hex, e.g. 5 or 0x05)`;
            if (errEl.style) errEl.style.display = "";
          }
          return;
        }
        this.submitL7Decode({
          pb: pbRaw,
          sb: sbRaw,
          direction,
          frame_type: frame_type,
          payload_hex: read(payloadInput),
        });
      });
    }
  }

  activateSection(targetID) {
    // Plan AD02: when navigating AWAY from the Vaillant B503 pane while a
    // live-monitor issuer token is held, fire an auto-disable so the
    // session doesn't linger. This runs BEFORE the section swap so any
    // follow-up render reflects the cleared token state.
    const previousTarget = this._activeSectionTarget;
    if (previousTarget === "section-vaillant-b503" && targetID !== "section-vaillant-b503") {
	  this._stopVaillantB503LiveMonitorSessionPolling();
      if (typeof this.handleVaillantB503NavAway === "function") {
        this.handleVaillantB503NavAway();
      }
    }
	if (previousTarget === "section-pairing" && targetID !== "section-pairing") {
	  this.clearPairingVisibilityAuthority();
	  this.clearPairingTopologyTree();
	}
    this._activeSectionTarget = targetID;
    if (targetID === "section-configuration" && !this._configView && !this._configBusy) {
      void this.requestConfiguration(false);
    }

    const sectionMap = {
      "section-registry": ["section-registry"],
      "section-semantic": ["section-semantic"],
      "section-bus": ["section-bus"],
      "section-projection": ["section-projection"],
      "section-explorer": ["section-explorer"],
      "section-adapter": ["section-adapter"],
      "section-timeline": ["section-timeline", "section-provenance"],
      "section-snapshots": ["section-snapshots", "section-snapshot-diff", "section-sessions"],
      "section-issue-builder": ["section-issue-builder"],
      "section-portal-catalog": ["section-portal-catalog"],
      "section-l7-catalog": ["section-l7-catalog"],
      "section-vaillant-b503": ["section-vaillant-b503"],
	  "section-pairing": ["section-pairing"],
    };
    const visible = new Set(sectionMap[targetID] || [targetID]);
    visible.add("section-search");
    this.querySelectorAll("main .registry-preview").forEach((section) => {
      const id = section.id || section.getAttribute("data-section");
      section.style.display = visible.has(id) ? "" : "none";
    });
    this.querySelectorAll("[data-nav-target]").forEach((btn) => {
      const active = btn.getAttribute("data-nav-target") === targetID;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-current", active ? "page" : "false");
    });
    // First time the L7 Catalog section is activated, kick off the
    // services list fetch so the panel isn't empty. Subsequent clicks
    // require an explicit "Refresh Services" press — this mirrors how
    // the explorer section loads its device list lazily.
    if (targetID === "section-explorer" && this._driverPages?.has("explorer")) {
      void this.initExplorer();
    }
    if (targetID === "section-l7-catalog" && !this._l7CatalogLoaded) {
      // Without a driver that describes the page there is nothing to read.
      if (!this._driverPages?.has("l7-catalog")) {
        return;
      }
      this._l7CatalogLoaded = true;
      if (typeof this.refreshL7Services === "function") {
        this.refreshL7Services();
      }
    }
    if (targetID === "section-portal-catalog" && this._portalCatalogEndpoint) {
      void this.refreshPortalCatalog();
    }
    if (targetID === "section-vaillant-b503") {
      // Target-selection paths publish PENDING synchronously and complete their
      // own ordered cleanup/probe sequence. Suppress only that same synchronous
      // activation; a later nav re-entry is a bounded retry for a stalled probe.
      if (this._targetListUnavailable) {
        void this._readDriverDevices().catch(() => {});
      } else if (!this._vaillantB503QualificationStarting && typeof this.refreshVaillantB503Capability === "function") {
        this.refreshVaillantB503Capability();
      }
    }
	if (targetID === "section-pairing") {
	  void this.refreshPairingStatus().catch((error) => this.showPairingError(error));
	}
  }

  configurationOptions(record = this._configDraft) {
    if (!record) return [];
    return [
      ...record.drivers.map((driver, index) => ({ label: `Driver ${driver.driver_id}`, value: driver.enabled, state: this._configView?.state?.drivers?.find((row) => row.driver_id === driver.driver_id), set: (value) => { record.drivers[index].enabled = value; } })),
      ...["graphql", "mcp"].map((key) => ({ label: `${key === "graphql" ? "GraphQL" : "MCP"} sharing`, value: record.sharing[key], state: this._configView?.state?.sharing?.[key], set: (value) => { record.sharing[key] = value; } })),
      { label: "Adapter proxy", value: record.adapter_proxy, state: this._configView?.state?.adapter_proxy, set: (value) => { record.adapter_proxy = value; } },
      { label: "Matter output binding", value: record.output_bindings.matter, state: this._configView?.state?.output_bindings?.matter, set: (value) => { record.output_bindings.matter = value; } },
    ];
  }

  renderConfiguration() {
    const fields = this.querySelector('[data-role="config-fields"]');
    if (!fields) return;
    const editable = this.configurationOptions().map((option, index) => {
      const state = option.state;
      const unavailable = this._configView?.historical || !state || state.status === "withheld" || state.status === "error" || state.reason === "evidence_unavailable";
      const effective = unavailable ? "Unavailable" : state.effective === true ? "Enabled" : state.effective === false ? "Disabled" : "Unknown";
      return `<p><label><input type="checkbox" data-config-index="${index}" ${option.value ? "checked" : ""} ${this._configBusy ? "disabled" : ""}> ${escapeHtml(option.label)} desired selection</label><br><span>Saved desired: ${state?.desired === true ? "Selected" : state?.desired === false ? "Unselected" : "Unknown"}; Effective: ${effective}; Status: ${escapeHtml(state?.status || "unknown")}; Reason: ${escapeHtml(state?.reason || "unavailable")}${configRecoveryText(state?.recovery)}${configFailureText(state?.failure)}</span></p>`;
    });
    const diagnostics = (this._configView?.state?.drivers || [])
      .filter((state) => state.desired === null && (state.recovery || state.failure))
      .map((state) => `<p>Driver ${escapeHtml(state.driver_id)}; Status: ${escapeHtml(state.status)}; Reason: ${escapeHtml(state.reason)}${configRecoveryText(state.recovery)}${configFailureText(state.failure)}</p>`);
    fields.innerHTML = [...editable, ...diagnostics].join("");
    fields.querySelectorAll("[data-config-index]").forEach((input) => {
      input.addEventListener("change", () => {
        this.configurationOptions()[Number(input.getAttribute("data-config-index"))]?.set(input.checked);
      });
    });
    const save = this.querySelector('[data-role="config-save"]');
    const reload = this.querySelector('[data-role="config-reload"]');
    if (save) save.disabled = this._configBusy || !this._configDraft;
    if (reload) reload.disabled = this._configBusy;
  }

  async requestConfiguration(save) {
    if (this._configBusy || (save && !this._configDraft)) return false;
    const request = (this._configRequest || 0) + 1;
    this._configRequest = request;
    const controller = new AbortController();
    this._configAbort = controller;
    this._configBusy = true;
    const notice = this.querySelector('[data-role="config-notice"]');
    if (notice) notice.textContent = save ? "Saving desired choices; effective state awaits API readback." : "Loading saved configuration.";
    this.renderConfiguration();
    const timer = setTimeout(() => controller.abort(), 5000);
    try {
      const response = await fetch("api/v1/config", {
        method: save ? "PUT" : "GET", signal: controller.signal,
        ...(save ? { headers: { "Content-Type": "application/json" }, body: JSON.stringify(this._configDraft) } : {}),
      });
      const view = await response.json();
      if (request !== this._configRequest) return false;
      if (controller.signal.aborted) throw new Error("request timed out");
      let problem;
      if (!response.ok || view.error) {
        const code = typeof view.error?.code === "string" ? view.error.code : "request_failed";
        const step = typeof view.error?.next_step === "string" ? view.error.next_step : "retry or reload saved choices";
        problem = new Error(`${code}: ${step}`);
        if (view.historical !== true) {
          if (view.desired === null && Array.isArray(view.state?.drivers)) this._configView = view;
          throw problem;
        }
      }
      const record = view.desired;
      if (!record || record.format !== "helianthus.portal-config/v1" || typeof record.revision !== "string" ||
          !Array.isArray(record.drivers) || record.drivers.some((row) => typeof row.driver_id !== "string" || typeof row.enabled !== "boolean") ||
          typeof record.sharing?.graphql !== "boolean" || typeof record.sharing?.mcp !== "boolean" ||
          typeof record.adapter_proxy !== "boolean" || typeof record.output_bindings?.matter !== "boolean") {
        throw new Error("Configuration readback unavailable");
      }
      this._configView = view;
      // Only the closed desired record is sent back; host binding evidence is never browser input.
      // Historical readback refreshes saved choices without discarding rejected edits.
      if (!view.historical || !this._configDraft) this._configDraft = { format: record.format, revision: record.revision,
        drivers: record.drivers.map(({ driver_id, enabled }) => ({ driver_id, enabled })),
        sharing: { graphql: record.sharing.graphql, mcp: record.sharing.mcp },
        adapter_proxy: record.adapter_proxy, output_bindings: { matter: record.output_bindings.matter } };
      if (problem) throw problem;
      if (view.historical) throw new Error("Configuration readback unavailable");
      if (notice) notice.textContent = save ? "Desired choices saved. Effective state is reported separately by the API." : "Saved choices loaded. Selections express desired configuration only.";
      return true;
    } catch (error) {
      if (request === this._configRequest && this._configView) this._configView = { ...this._configView, historical: true };
      if (request === this._configRequest && notice) notice.textContent = `Configuration problem: ${controller.signal.aborted ? "request timed out" : error.message}. Your input is retained. Reload saved choices to discard edits.`;
      return false;
    } finally {
      clearTimeout(timer);
      if (request === this._configRequest) {
        this._configBusy = false;
        this.renderConfiguration();
      }
    }
  }

  async loadStatus(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    const statusEl = this.querySelector('[data-role="status"]');
    const metaEl = this.querySelector('[data-role="meta"]');
    const listEl = this.querySelector('[data-role="registry-list"]');
    const semanticEl = this.querySelector('[data-role="semantic-list"]');
    const busObservabilityEl = this.querySelector('[data-role="bus-observability"]');
    const projectionEl = this.querySelector('[data-role="projection-list"]');
    const searchInput = this.querySelector('[data-role="search-input"]');
    const searchList = this.querySelector('[data-role="search-list"]');
    const timelineList = this.querySelector('[data-role="timeline-list"]');
    const provenanceList = this.querySelector('[data-role="provenance-list"]');
    const snapshotsList = this.querySelector('[data-role="snapshots-list"]');
    const retentionInput = this.querySelector('[data-role="snapshot-retention"]');
    const diffList = this.querySelector('[data-role="snapshot-diff-list"]');
    const sessionsList = this.querySelector('[data-role="sessions-list"]');
    const issuePreview = this.querySelector('[data-role="issue-preview"]');
    try {
      const requestInit = lifecycleAbort ? { signal: lifecycleAbort.signal } : undefined;
      const [healthRes, bootstrapRes] = await Promise.all([
        fetch("api/v1/health", requestInit),
        fetch("api/v1/bootstrap", requestInit),
      ]);
      const health = await healthRes.json();
      const bootstrap = await bootstrapRes.json();
      if (!isActive()) {
        return;
      }
      if (statusEl) {
        const gatewayVersion = typeof health.gateway_version === "string" && health.gateway_version
          ? health.gateway_version
          : "dev";
        statusEl.textContent = `Gateway ${health.status} (${gatewayVersion})`;
      }
      const capabilities = bootstrap.capabilities || {};
      const gqlEndpoint = bootstrapEndpoint(bootstrap?.endpoints?.graphql);
      this._graphqlEndpoint = gqlEndpoint;
      this._semanticGraphqlEndpoint = gqlEndpoint;
      this._portalRead = bootstrap.portal_read;
	  this._portalCatalogEndpoint = bootstrapEndpoint(bootstrap?.endpoints?.portal_catalog);
      this._subscriptionEndpoint = bootstrapEndpoint(bootstrap?.endpoints?.subscriptions);
	  this.applyCapabilityState(capabilities);
	  this.setNavState("pairing", Boolean(gqlEndpoint));
	  this.setNavState("portal-catalog", Boolean(this._portalCatalogEndpoint));
	  this.setPortalCatalogRefreshState(Boolean(this._portalCatalogEndpoint));
	  void this.refreshPortalCatalog(this._portalCatalogEndpoint, lifecycleToken, lifecycleAbort);
      if (this.driverPagesInterval) clearInterval(this.driverPagesInterval);
      this.driverPagesInterval = this._portalCatalogEndpoint
        ? setInterval(() => void this.refreshDriverPages(), DRIVER_PAGE_POLL_INTERVAL_MS)
        : undefined;
	  this.applyPVCapabilityState(capabilities);
      if (this._capabilitySemanticPV) {
        await this.refreshPV();
        if (this.pvInterval) clearInterval(this.pvInterval);
        this.pvInterval = setInterval(() => this.refreshPV(), 5000);
      }
      const firstEnabled = this.querySelector("[data-nav-target]:not([disabled])");
      if (firstEnabled) {
        this.activateSection(firstEnabled.getAttribute("data-nav-target"));
      }
      if (metaEl) {
        const caps = capabilities;
        const enabled = Object.keys(caps).filter((key) => caps[key]).length;
        metaEl.textContent =
          `Portal capabilities: ${enabled}/${Object.keys(caps).length || 0} enabled. GraphQL=${bootstrap.endpoints?.graphql || "n/a"}`;
      }
      if (searchInput) {
        searchInput.disabled = !capabilities.search;
        searchInput.title = capabilities.search ? "" : "Search is unavailable (no data providers)";
      }
      if (capabilities.registry && listEl) {
        await this.loadRegistryPreview(listEl, lifecycleToken, lifecycleAbort);
      }
      this.setNavState("semantic", Boolean(this._portalCatalogEndpoint) || capabilities.semantic_pv);
      if (semanticEl) {
        await this.loadSemanticPreview(semanticEl, lifecycleToken, lifecycleAbort);
      }
      if (busObservabilityEl) {
        busObservabilityEl.innerHTML = capabilities.bus_observability
          ? "<li>Loading bus observability...</li>"
          : "<li>Bus observability unavailable.</li>";
      }
      if (capabilities.bus_observability) {
        if (!(await this.refreshBusObservability(lifecycleToken, lifecycleAbort))) {
          return;
        }
        if (!isActive()) {
          return;
        }
        if (this.busObservabilityInterval) {
          clearInterval(this.busObservabilityInterval);
        }
        this.busObservabilityInterval = setInterval(() => {
          this.refreshBusObservability();
        }, 3000);
      }
      if (capabilities.projection && projectionEl) {
        if (!(await this.loadProjectionPreview(projectionEl, lifecycleToken, lifecycleAbort))) {
          return;
        }
      }
      if (searchList) {
        searchList.innerHTML = capabilities.search
          ? "<li>Type at least 2 characters to search across registry, semantic and projection layers.</li>"
          : "<li>Search unavailable: no readable layers enabled.</li>";
      }
      if (capabilities.stream) {
        if (!this.startStream(lifecycleToken, lifecycleAbort)) {
          return;
        }
      }
      if (timelineList) {
        timelineList.innerHTML = capabilities.timeline
          ? "<li>Loading timeline events...</li>"
          : "<li>Timeline unavailable: stream capability disabled.</li>";
      }
      if (capabilities.timeline) {
        if (!(await this.refreshTimeline(lifecycleToken, lifecycleAbort))) {
          return;
        }
        if (!isActive()) {
          return;
        }
        if (this.timelineInterval) {
          clearInterval(this.timelineInterval);
        }
        this.timelineInterval = setInterval(() => {
          this.refreshTimeline();
        }, 3000);
      }
      if (provenanceList) {
        provenanceList.innerHTML = capabilities.provenance
          ? "<li>Loading provenance records...</li>"
          : "<li>Provenance unavailable: stream capability disabled.</li>";
      }
      if (capabilities.provenance) {
        if (!(await this.refreshProvenance(lifecycleToken, lifecycleAbort))) {
          return;
        }
        if (!isActive()) {
          return;
        }
        if (this.provenanceInterval) {
          clearInterval(this.provenanceInterval);
        }
        this.provenanceInterval = setInterval(() => {
          this.refreshProvenance();
        }, 4000);
      }
      if (snapshotsList) {
        snapshotsList.innerHTML = capabilities.snapshots
          ? "<li>Loading snapshot store...</li>"
          : "<li>Snapshots unavailable: stream capability disabled.</li>";
      }
      if (capabilities.snapshots) {
        if (!(await this.refreshSnapshots(lifecycleToken, lifecycleAbort))) {
          return;
        }
        if (!isActive()) {
          return;
        }
        const retention = await this.fetchSnapshotRetention();
        if (retentionInput && retention > 0) {
          retentionInput.value = String(retention);
        }
        if (this.snapshotInterval) {
          clearInterval(this.snapshotInterval);
        }
        this.snapshotInterval = setInterval(() => {
          this.refreshSnapshots();
        }, 5000);
      }
      if (diffList) {
        diffList.innerHTML = capabilities.snapshot_diff
          ? "<li>Select snapshot IDs and run diff.</li>"
          : "<li>Snapshot diff unavailable.</li>";
      }
      if (sessionsList) {
        sessionsList.innerHTML = capabilities.sessions
          ? "<li>Loading sessions...</li>"
          : "<li>Sessions unavailable.</li>";
      }
      if (capabilities.sessions) {
        if (!(await this.refreshSessions(lifecycleToken, lifecycleAbort))) {
          return;
        }
      }
      if (issuePreview) {
        issuePreview.textContent = capabilities.issue_builder
          ? "Issue builder ready. Fill fields and generate draft."
          : "Issue builder unavailable.";
      }
      if (capabilities.semantic) {
        if (!isActive()) {
          return;
        }
        await this.refreshAdapterInfo();
        if (!isActive()) {
          return;
        }
        this.armAdapterInfoInterval(lifecycleToken, lifecycleAbort);
      }
    } catch (err) {
      if (!this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort)) {
        return;
      }
      if (statusEl) {
        statusEl.textContent = "Gateway unavailable";
      }
      if (metaEl) {
        metaEl.textContent = "Bootstrap fetch failed";
      }
      console.error("portal bootstrap failed", err);
    }
  }

  applyCapabilityState(capabilities) {
    const cap = capabilities || {};
    this.setNavState("registry", cap.registry);
    this.setNavState("semantic", cap.semantic || cap.semantic_pv);
    this.setNavState("bus", cap.bus_observability);
    this.setNavState("projection", cap.projection);
    this.setNavState("adapter", cap.semantic);
    this.setNavState("timeline", cap.timeline || cap.provenance);
    this.setNavState("snapshots", cap.snapshots || cap.snapshot_diff);
    this.setNavState("issue-builder", cap.issue_builder);
    // Vaillant B503 nav — stays enabled whenever the pane exists so the
    // operator can navigate in and see an unavailable/placeholder state
    // surfaced from the GraphQL vaillant_capabilities query. If the whole
    // vaillant surface is gated by a bootstrap-level flag we honor it;
    // otherwise default to enabled (the pane itself fails closed).
    const vaillantFlag = cap.vaillant_b503 === undefined ? true : Boolean(cap.vaillant_b503);
    this.setNavState("vaillant-b503", vaillantFlag);
    this._capabilityVaillantB503 = vaillantFlag;
  }

  _portalCatalogAppend(parent, tag, text, className) {
    if (!parent || !document.createElement) return null;
    const node = document.createElement(tag);
    if (className) node.className = className;
    node.textContent = catalogText(text);
    parent.append(node);
    return node;
  }

  setPortalCatalogRefreshState(enabled) {
    const button = this.querySelector('[data-role="portal-catalog-refresh"]');
    if (button) button.disabled = !enabled;
  }

  setPortalCatalogNotice(message = "") {
    const notice = this.querySelector('[data-role="portal-catalog-notice"]');
    if (!notice) return;
    notice.textContent = message;
    notice.hidden = message.length === 0;
  }

  _renderPortalCatalogUnavailable(body, message = "Catalog unavailable. No admitted catalog is currently available.") {
    if (!body || this._portalCatalogHasValid) return;
    const unavailable = document.createElement ? document.createElement("p") : null;
    if (!unavailable) return;
    unavailable.className = "portal-catalog-unavailable";
    unavailable.textContent = message;
    body.replaceChildren(unavailable);
  }

  _renderPortalCatalog(catalog, body) {
    if (!body || !document.createElement) return false;
    const baseNodes = portalCatalogBaseNodeBudget(catalog);
    const renderedNodeBudget = portalCatalogNodeBudget(catalog);
    if (renderedNodeBudget > PORTAL_CATALOG_MAX_NODES || baseNodes > PORTAL_CATALOG_MAX_NODES || (catalog.resources.length > 0 && portalCatalogEvidencePageSize(catalog) < 1)) return false;
    const root = document.createElement("div");
    root.className = "portal-catalog-grid";
    let nodes = 1;
    const append = (parent, tag, value, className) => {
      if (nodes >= PORTAL_CATALOG_MAX_NODES) return null;
      const node = this._portalCatalogAppend(parent, tag, value, className);
      if (node) nodes += 1;
      return node;
    };
    const appendButton = (parent, label, disabled, handler) => {
      const button = append(parent, "button", label, "button portal-catalog-page");
      if (!button) return null;
      button.setAttribute("type", "button");
      button.setAttribute("data-catalog-control", label);
      button.disabled = disabled;
      button.addEventListener?.("click", handler);
      return button;
    };
    const resourcesByDomain = new Map(catalog.domains.map((domain) => [domain.pack.id, []]));
    const fieldsByResource = new Map(catalog.resources.map((resource) => [catalogResourceKey(resource), []]));
    for (const field of catalog.fields) fieldsByResource.get(catalogResourceKey(field))?.push(field);
    const actionsByResource = new Map(catalog.resources.map((resource) => [catalogResourceKey(resource), []]));
    for (const action of catalog.actions) actionsByResource.get(catalogResourceKey(action))?.push(action);

    let selectedIndex = this._portalCatalogResourceIndex;
    if (!Number.isInteger(selectedIndex) || selectedIndex < 0 || selectedIndex >= catalog.resources.length) {
      selectedIndex = catalog.resources.findIndex((resource) => (actionsByResource.get(catalogResourceKey(resource)) || []).some((action) => action.discoverable));
      if (selectedIndex < 0) selectedIndex = 0;
    }
    this._portalCatalogResourceIndex = selectedIndex;
    // The list shows the part of the resources that holds the selected one.
    const listStart = Math.floor(selectedIndex / PORTAL_CATALOG_MAX_RESOURCES) * PORTAL_CATALOG_MAX_RESOURCES;
    const listed = catalog.resources.slice(listStart, listStart + PORTAL_CATALOG_MAX_RESOURCES);
    for (const resource of listed) resourcesByDomain.get(resource.domain)?.push(resource);
    if (listed.length < catalog.resources.length) append(root, "p", `Listed resources: ${listStart + 1}-${listStart + listed.length} of ${catalog.resources.length}; Previous Resource and Next Resource reach the others`, "portal-catalog-state");

    for (const domain of catalog.domains) {
      const card = append(root, "section", "", "portal-catalog-domain");
      if (!card) return false;
      append(card, "h3", `${domain.pack.id}@${domain.pack.version} — ${domain.source_state}`);
      append(card, "p", `Source: ${domain.source_state}${domain.reason ? ` (${domain.reason})` : ""}`, "portal-catalog-state");
      for (const resource of resourcesByDomain.get(domain.pack.id) || []) {
        const resourceCard = append(card, "article", "", "portal-catalog-resource");
        if (!resourceCard) return false;
        append(resourceCard, "h4", resource.resource_id);
        append(resourceCard, "p", `state=${catalogBrief(resource.state, 80)}; contribution=${catalogBrief(resource.contribution_driver_id, 96)}/${catalogBrief(resource.contribution_manifest_id, 96)}@${catalogBrief(resource.contribution_manifest_version, 48)}`, "portal-catalog-state");
      }
    }
    const metadata = append(root, "section", "", "portal-catalog-summary");
    if (!metadata) return false;
    append(metadata, "h3", "Catalog metadata");
    for (const summary of portalCatalogMetadataSummaries(catalog)) append(metadata, "p", summary);
    const contributions = append(root, "section", "", "portal-catalog-summary");
    if (!contributions) return false;
    append(contributions, "h3", "Admitted contributions");
    const admitted = portalContributionWindow(catalog);
    for (const row of admitted.records) {
      for (const summary of portalContributionSummaries(row)) append(contributions, "p", summary);
    }
    if (admitted.omitted > 0) append(contributions, "p", catalogOmitted(admitted.omitted, "contribution(s)"));
    if (catalog.quarantines.length > 0) {
      const quarantines = append(root, "section", "", "portal-catalog-summary");
      if (!quarantines) return false;
      append(quarantines, "h3", "Quarantined contributions");
      for (const row of catalog.quarantines) append(quarantines, "p", `${row.driver_id}/${row.manifest_id}@${row.manifest_version}: ${row.reason}`);
    }

    if (catalog.resources.length > 0) {
      const selected = catalog.resources[selectedIndex];
      const detailRows = portalCatalogResourceDetailRows(selected, fieldsByResource.get(catalogResourceKey(selected)) || [], actionsByResource.get(catalogResourceKey(selected)) || [], resourcePeers(catalog, selected), pastResourcePeers(catalog, selected));
      const pageSize = portalCatalogEvidencePageSize(catalog);
      const pageCount = Math.max(1, Math.ceil(detailRows.length / pageSize));
      let page = this._portalCatalogEvidencePage;
      if (!Number.isInteger(page) || page < 0 || page >= pageCount) page = 0;
      this._portalCatalogEvidencePage = page;
      const pageStart = page * pageSize;
      const pageRows = detailRows.slice(pageStart, pageStart + pageSize);
      const detail = append(root, "section", "", "portal-catalog-detail");
      if (!detail) return false;
      append(detail, "h3", "Selected admitted resource");
      append(detail, "p", `Resource ${selectedIndex + 1} of ${catalog.resources.length}: ${catalogBrief(selected.resource_id, 160)}`);
      const rerender = () => this._renderPortalCatalog(catalog, body);
      appendButton(detail, "Previous Resource", selectedIndex === 0, () => {
        this._portalCatalogResourceIndex = Math.max(0, selectedIndex - 1);
        this._portalCatalogEvidencePage = 0;
        rerender();
      });
      appendButton(detail, "Next Resource", selectedIndex + 1 >= catalog.resources.length, () => {
        this._portalCatalogResourceIndex = Math.min(catalog.resources.length - 1, selectedIndex + 1);
        this._portalCatalogEvidencePage = 0;
        rerender();
      });
      append(detail, "p", `Resource page ${selectedIndex + 1} of ${catalog.resources.length}`);
      appendButton(detail, "Previous Evidence", page === 0, () => {
        this._portalCatalogEvidencePage = Math.max(0, page - 1);
        rerender();
      });
      appendButton(detail, "Next Evidence", page + 1 >= pageCount, () => {
        this._portalCatalogEvidencePage = Math.min(pageCount - 1, page + 1);
        rerender();
      });
      append(detail, "p", `Evidence page ${page + 1} of ${pageCount}; page size ${pageSize}; rows ${pageRows.length === 0 ? 0 : pageStart + 1}-${pageStart + pageRows.length} of ${detailRows.length}`);
      for (const row of pageRows) {
        const node = append(detail, row.tag, row.text, row.className);
        if (!node) return false;
        if (row.action) {
          node.setAttribute("type", "button");
          node.disabled = true;
        }
      }
    }
    if (nodes > PORTAL_CATALOG_MAX_NODES) return false;
    const focused = document.activeElement;
    const restoreFocus = focused && body.contains?.(focused);
    const control = restoreFocus ? focused.getAttribute("data-catalog-control") : null;
    body.replaceChildren(root);
    if (restoreFocus) {
      const replacement = control ? body.querySelector(`[data-catalog-control="${control}"]`) : null;
      const target = replacement && !replacement.disabled ? replacement : this.querySelector('[data-role="portal-catalog-refresh"]');
      target?.focus();
    }
    return true;
  }

  async refreshSemanticGraph() {
    const nav = this.querySelector('[data-role="semantic-graph-nav"]');
    const output = this.querySelector('[data-role="semantic-graph-view"]');
    const notice = this.querySelector('[data-role="semantic-graph-notice"]');
    const endpoint = this._semanticGraphqlEndpoint;
    if (!nav || !output || !notice) return;
    if (!semanticEndpoint(endpoint)) { notice.textContent = "Semantic graph unavailable."; return; }
    this._semanticGraphRequest?.controller.abort();
    // A refresh drops the pending view, but not the last valid view.
    const dropPendingView = () => {
      this._semanticGraphViewRequest?.controller.abort();
      this._semanticGraphViewRequest = undefined;
      output.setAttribute("aria-busy", "false");
    };
    dropPendingView();
    const request = beginPortalCatalogRequestAbort(this.bootstrapLifecycleAbort);
    this._semanticGraphRequest = request;
    const current = () => this._semanticGraphRequest === request && !request.controller.signal.aborted;
    try {
      const admitted = await readPortalGraph(endpoint, "semantic_element_catalog", {}, request.controller.signal);
      if (!current()) return;
      dropPendingView();
      this._semanticGraphCatalog = admitted;
      // The navigation and the view outlive a refused refresh, so their buttons
      // read with the last admitted catalog and depend on no refresh.
      const readView = async (kind, id) => {
        const catalog = this._semanticGraphCatalog;
        this._semanticGraphViewRequest?.controller.abort();
        const active = beginPortalCatalogRequestAbort(this.bootstrapLifecycleAbort);
        this._semanticGraphViewRequest = active;
        const fresh = () => this._semanticGraphViewRequest === active;
        const readCut = (cut) => {
          const walk = graphWalk(catalog);
          return readPortalGraphView(async (field, args) => walk(await readPortalGraph(endpoint, field, args, active.controller.signal), field, args), catalog, kind, id, cut);
        };
        output.setAttribute("aria-busy", "true");
        notice.textContent = "Loading semantic graph view.";
        try {
          const { result, portalCatalog, withheld } = kind === "lens"
            ? await readLensContributions(readCut, this._admittedPortalCatalog, this._portalCatalogEndpoint, active.controller.signal)
            : { result: await readCut(), portalCatalog: this._admittedPortalCatalog };
          if (!fresh() || active.controller.signal.aborted) return;
          const shown = kind === "lens" && portalCatalog ? lensViewResources(portalCatalog, result) : [];
          const undecided = shown.length ? undecidedLenses(portalCatalog, shown) : [];
          const lensMembers = await readUndecidedMembers(endpoint, catalog, undecided, shown, active.controller.signal);
          if (!fresh() || active.controller.signal.aborted) return;
          renderPortalGraphView(output, catalog, result, kind, id, portalCatalog, (resourceID) => void readView("resource", resourceID), lensMembers);
          notice.textContent = withheld ? "Contributions are not shown. No catalog of the same cut as this view could be read." : "";
        } catch {
          if (fresh()) notice.textContent = "Semantic graph view unavailable. The last valid view is unchanged.";
        } finally {
          active.cleanup();
          if (fresh()) output.setAttribute("aria-busy", "false");
        }
      };
      renderPortalGraphNavigation(nav, admitted, (kind, id) => void readView(kind, id));
      notice.textContent = "";
    } catch {
      if (this._semanticGraphRequest === request) notice.textContent = "Semantic graph unavailable. The last valid view is unchanged.";
    } finally {
      request.cleanup();
    }
  }

  async refreshPortalCatalog(endpoint = this._portalCatalogEndpoint, lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const body = this.querySelector('[data-role="portal-catalog-body"]');
    const requestGeneration = (this._portalCatalogRequestGeneration || 0) + 1;
    this._portalCatalogRequestGeneration = requestGeneration;
    const isCurrent = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort) && this._portalCatalogRequestGeneration === requestGeneration;
    const showFailure = (message) => {
      if (!isCurrent()) return;
      if (this._portalCatalogHasValid) {
        this.setPortalCatalogNotice(`${message} Showing the last valid catalog snapshot.`);
        return;
      }
      this.setPortalCatalogNotice(message);
      this._renderPortalCatalogUnavailable(body, message);
    };
    if (typeof endpoint !== "string" || endpoint.length === 0 || !body) {
      body?.setAttribute("aria-busy", "false");
      showFailure("Catalog unavailable. No admitted catalog is currently available.");
      return false;
    }
    this._portalCatalogRequestAbort?.abort();
    const requestAbort = beginPortalCatalogRequestAbort(lifecycleAbort);
    this._portalCatalogRequestAbort = requestAbort;
    body.setAttribute("aria-busy", "true");
    try {
      const response = await fetch(endpoint, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ operationName: "PortalCatalogV1", variables: {} }),
        signal: requestAbort.controller.signal,
      });
      if (!response.ok) throw new Error("portal catalog unavailable");
      const payload = await response.json();
      const catalog = payload?.data?.portalCatalogV1;
      if (Array.isArray(payload?.errors) || !validatePortalCatalog(catalog)) throw new Error("invalid portal catalog");
      if (!isCurrent()) return false;
      this.applyDriverPages(catalog);
      this._portalCatalogResourceIndex = undefined;
      this._portalCatalogEvidencePage = 0;
      if (!this._renderPortalCatalog(catalog, body)) {
        showFailure("Catalog refresh rejected: too many admitted records to render safely.");
        return false;
      }
      this._portalCatalogHasValid = true;
      this._admittedPortalCatalog = catalog;
      this.setPortalCatalogNotice();
      return true;
    } catch {
      showFailure(requestAbort.timedOut ? "Catalog refresh timed out." : "Catalog refresh failed.");
      return false;
    } finally {
      requestAbort.cleanup();
      if (this._portalCatalogRequestAbort === requestAbort) {
        this._portalCatalogRequestAbort = undefined;
        body.setAttribute("aria-busy", "false");
      }
    }
  }

  // Reads the catalog for the driver pages alone, so that a page follows its
  // driver while the Catalog section keeps its place. A failed read leaves the
  // navigation as it is.
  async refreshDriverPages(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const endpoint = this._portalCatalogEndpoint;
    if (!endpoint) return;
    const requestAbort = beginPortalCatalogRequestAbort(lifecycleAbort);
    try {
      const response = await fetch(endpoint, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ operationName: "PortalCatalogV1", variables: {} }),
        signal: requestAbort.controller.signal,
      });
      const payload = await response.json();
      const catalog = payload?.data?.portalCatalogV1;
      if (!response.ok || Array.isArray(payload?.errors) || !validatePortalCatalog(catalog)) return;
      if (this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort)) this.applyDriverPages(catalog);
    } catch {
      // The next read tries again.
    } finally {
      requestAbort.cleanup();
    }
  }

  applyDriverPages(catalog) {
    const members = new Set();
    for (const descriptor of Array.isArray(catalog?.descriptors) ? catalog.descriptors : []) {
      for (const diagnostic of Array.isArray(descriptor?.diagnostics) ? descriptor.diagnostics : []) {
        members.add(diagnostic?.member_id);
      }
    }
    const previous = this._driverPages || new Set();
    const served = new Set(DRIVER_PAGES.filter((page) => members.has(page.member)).map((page) => page.name));
    this._driverPages = served;
    for (const page of DRIVER_PAGES) {
      const button = this.querySelector(`[data-role="nav-${page.name}"]`);
      if (button) button.hidden = !served.has(page.name);
      this.setNavState(page.name, served.has(page.name));
    }
    const gone = DRIVER_PAGES.filter((page) => previous.has(page.name) && !served.has(page.name));
    if (gone.length === 0) return;
    // What a page showed belonged to the instance that has stopped.
    this._nativeMethodKeys = undefined;
    if (gone.some((page) => page.name === "explorer")) this.clearExplorer();
    if (gone.some((page) => page.name === "l7-catalog")) this._l7CatalogLoaded = false;
    if (gone.some((page) => page.section === this._activeSectionTarget)) {
      const first = this.querySelector("[data-nav-target]:not([disabled])");
      if (first) this.activateSection(first.getAttribute("data-nav-target"));
    }
  }

  setNavState(name, enabled) {
    const button = this.querySelector(`[data-role="nav-${name}"]`);
    if (!button) {
      return;
    }
    button.disabled = !enabled;
    button.classList.toggle("enabled", Boolean(enabled));
    const bullet = button.querySelector(".nav-bullet");
    if (bullet) {
      bullet.classList.toggle("available", Boolean(enabled));
      bullet.classList.toggle("unavailable", !enabled);
    }
  }

  async refreshBusObservability(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    const listEl = this.querySelector('[data-role="bus-observability"]');
    const bannerEl = this.querySelector('[data-role="bus-banner"]');
    if (!listEl || !bannerEl) {
      return true;
    }
    try {
      const response = await fetch("api/v1/bus/observability");
      if (!response.ok) {
        throw new Error(`status ${response.status}`);
      }
      const payload = await response.json();
      if (!isActive()) {
        return false;
      }
      const summary = payload && payload.status ? payload : payload?.summary;
      if (!summary || !summary.status) {
        throw new Error("missing status");
      }
      const status = summary.status || {};
      const capability = status.capability || {};
      const warmup = status.warmup || {};
      const degraded = status.degraded || {};
      const feature_flags = status.feature_flags || {};
      const transport_class = String(status.transport_class || "unknown");
      const passive_state = String(warmup.state || capability.passive_state || "unknown");
      const warmupState = passive_state === "warming_up";
      const degradedState = !warmupState && degraded.active === true;
      const unavailableState =
        !warmupState &&
        !degradedState &&
        (passive_state === "unavailable" || capability.passive_supported === false);
      const viewState = warmupState
        ? "warming_up"
        : degradedState
          ? "degraded"
          : unavailableState
            ? "unavailable"
            : "available";

      const stateLabel = {
        available: "Passive observability available",
        warming_up: "Passive warmup in progress",
        degraded: "Observability degraded",
        unavailable: "Passive observability unavailable",
      }[viewState] || "Passive observability state unknown";

      const reasons = Array.isArray(degraded.reasons) ? degraded.reasons : [];
      const endpoint = capability.endpoint_state ? ` endpoint=${capability.endpoint_state}` : "";
      const connected = capability.tap_connected === true ? " connected" : " disconnected";
      let bannerText = `${stateLabel} (${transport_class}${endpoint}${connected})`;
      if (transport_class === "ebusd-tcp" && (viewState === "degraded" || viewState === "unavailable")) {
        bannerText += " | ebusd-tcp transport limits passive observe-first coverage.";
      }
      bannerEl.className = `bus-banner bus-state-${viewState}`;
      bannerEl.textContent = bannerText;

      const elapsed_seconds = Number(warmup.elapsed_seconds);
      const elapsedLabel = Number.isFinite(elapsed_seconds) ? `${formatFixed(elapsed_seconds, 1)}s` : "n/a";
      const completed_transactions = formatInteger(warmup.completed_transactions);
      const required_transactions = formatInteger(warmup.required_transactions);
      const passive_reason = capability.passive_reason ? String(capability.passive_reason) : "none";
      const warmupBlocker = warmup.blocker ? String(warmup.blocker) : "none";
      const completion_mode = warmup.completion_mode ? String(warmup.completion_mode) : "n/a";
      const normalization = Array.isArray(feature_flags.normalizations) && feature_flags.normalizations.length > 0
        ? feature_flags.normalizations.join(", ")
        : "none";

      const rows = [
        `transport=${escapeHtml(transport_class)} passive_supported=${escapeHtml(formatYesNo(capability.passive_supported))} passive_available=${escapeHtml(formatYesNo(capability.passive_available))}`,
        `passive_state=${escapeHtml(passive_state)} passive_reason=${escapeHtml(passive_reason)}`,
        `warmup blocker=${escapeHtml(warmupBlocker)} elapsed=${escapeHtml(elapsedLabel)} transactions=${escapeHtml(completed_transactions)}/${escapeHtml(required_transactions)} completion_mode=${escapeHtml(completion_mode)}`,
        `feature_flags observe_first_enabled=${escapeHtml(formatYesNo(feature_flags.observe_first_enabled))} state_direct_apply=${escapeHtml(formatYesNo(feature_flags.passive_state_direct_apply))} config_direct_apply=${escapeHtml(formatYesNo(feature_flags.passive_config_direct_apply))} external_write_policy=${escapeHtml(String(feature_flags.external_write_policy || "n/a"))} normalizations=${escapeHtml(normalization)}`,
      ];
      if (reasons.length > 0) {
        rows.push(`degraded_reasons=${escapeHtml(reasons.join(", "))}`);
      }
      listEl.innerHTML = rows.map((row) => `<li>${row}</li>`).join("");
    } catch (err) {
      if (!isActive()) {
        return false;
      }
      bannerEl.className = "bus-banner bus-state-unavailable";
      bannerEl.textContent = "Bus observability endpoint unavailable";
      listEl.innerHTML = "<li>Bus observability fetch failed.</li>";
      console.error("bus observability query failed", err);
    }
    return true;
  }

  startStream(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    if (!this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort)) {
      return false;
    }
    const streamStatus = this.querySelector('[data-role="stream-status"]');
    if (this.streamSource) {
      this.streamSource.close();
      this.streamSource = undefined;
    }
    const source = new EventSource("api/v1/stream?max_events_per_second=2&interval_ms=1000");
    this.streamSource = source;
    source.addEventListener("update", (event) => {
      if (!this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort)) {
        return;
      }
      if (!streamStatus) {
        return;
      }
      try {
        const payload = JSON.parse(event.data);
        const layer = payload.layer || "unknown";
        const at = payload.at || "n/a";
        streamStatus.textContent = `Stream live: layer=${layer} at=${at}`;
        this.scheduleTimelineRefresh();
        this.scheduleProvenanceRefresh();
        this.refreshBusObservability(lifecycleToken, lifecycleAbort);
        this.refreshSnapshots(lifecycleToken, lifecycleAbort);
        const regCount = payload.payload?.registry?.device_count;
        if (regCount !== undefined && regCount !== this._lastRegistryDeviceCount) {
          this._lastRegistryDeviceCount = regCount;
          const listEl = this.querySelector('[data-role="registry-list"]');
          if (listEl) {
            this.loadRegistryPreview(listEl, lifecycleToken, lifecycleAbort);
          }
        }
      } catch (err) {
        streamStatus.textContent = "Stream payload parse error";
      }
    });
    source.onerror = () => {
      if (!this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort)) {
        return;
      }
      if (streamStatus) {
        streamStatus.textContent = "Stream disconnected";
      }
    };
    return true;
  }

  scheduleTimelineRefresh() {
    if (this.timelineTimer) {
      clearTimeout(this.timelineTimer);
    }
    this.timelineTimer = setTimeout(() => {
      this.refreshTimeline();
    }, 220);
  }

  async refreshTimeline(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    const timelineList = this.querySelector('[data-role="timeline-list"]');
    const correlationInput = this.querySelector('[data-role="timeline-correlation"]');
    if (!timelineList) {
      return true;
    }
    try {
      const correlation = correlationInput ? String(correlationInput.value || "").trim() : "";
      const query = new URLSearchParams();
      query.set("limit", "8");
      if (correlation.length > 0) {
        query.set("correlation_id", correlation);
      }
      const response = await fetch(`api/v1/timeline/events?${query.toString()}`);
      const payload = await response.json();
      if (!isActive()) {
        return false;
      }
      const items = Array.isArray(payload.items) ? payload.items : [];
      if (items.length === 0) {
        timelineList.innerHTML = "<li>No timeline events yet.</li>";
        return true;
      }
      timelineList.innerHTML = items
        .map((item) => {
          const layer = escapeHtml(item.layer || "unknown");
          const corr = escapeHtml(item.correlation_id || "n/a");
          const at = escapeHtml(item.at || "n/a");
          const hasPayload = item.payload && Object.keys(item.payload).length > 0;
          const payloadBlock = hasPayload
            ? `<details><summary>payload</summary><pre style="max-height:200px;overflow:auto;font-size:0.85em">${escapeHtml(JSON.stringify(item.payload, null, 2))}</pre></details>`
            : "";
          return `<li><span class="pill">${layer}</span> <strong>${corr}</strong> <span class="muted-inline">${at}</span>${payloadBlock}</li>`;
        })
        .join("");
    } catch (err) {
      if (!isActive()) {
        return false;
      }
      timelineList.innerHTML = "<li>Timeline query failed.</li>";
      console.error("timeline query failed", err);
    }
    return true;
  }

  scheduleProvenanceRefresh() {
    if (this.provenanceTimer) {
      clearTimeout(this.provenanceTimer);
    }
    this.provenanceTimer = setTimeout(() => {
      this.refreshProvenance();
    }, 220);
  }

  async refreshProvenance(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    const provenanceList = this.querySelector('[data-role="provenance-list"]');
    const provenanceCorrelation = this.querySelector('[data-role="provenance-correlation"]');
    if (!provenanceList) {
      return true;
    }
    try {
      const correlation = provenanceCorrelation ? String(provenanceCorrelation.value || "").trim() : "";
      const query = new URLSearchParams();
      query.set("limit", "8");
      if (correlation.length > 0) {
        query.set("correlation_id", correlation);
      }
      const response = await fetch(`api/v1/provenance/events?${query.toString()}`);
      const payload = await response.json();
      if (!isActive()) {
        return false;
      }
      const items = Array.isArray(payload.items) ? payload.items : [];
      if (items.length === 0) {
        provenanceList.innerHTML = "<li>No provenance records yet.</li>";
        return true;
      }
      provenanceList.innerHTML = items
        .map((item) => {
          const source = escapeHtml(item.source || "unknown");
          const corr = escapeHtml(item.correlation_id || "n/a");
          const keys = Array.isArray(item.payload_keys) ? item.payload_keys.join(",") : "";
          const confidence = Number(item.confidence || 0).toFixed(2);
          const decodePath = Array.isArray(item.decode_path) && item.decode_path.length > 0
            ? ` path=${escapeHtml(item.decode_path.join(" → "))}`
            : "";
          return `<li><span class="pill">prov</span> <strong>${corr}</strong> <span class="muted-inline">${source} keys=${escapeHtml(keys)} conf=${confidence}${decodePath}</span></li>`;
        })
        .join("");
    } catch (err) {
      if (!isActive()) {
        return false;
      }
      provenanceList.innerHTML = "<li>Provenance query failed.</li>";
      console.error("provenance query failed", err);
    }
    return true;
  }

  async fetchSnapshotRetention() {
    try {
      const response = await fetch("api/v1/snapshots/retention");
      const payload = await response.json();
      return Number(payload.max_snapshots || 0);
    } catch (err) {
      return 0;
    }
  }

  async refreshSnapshots(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    const list = this.querySelector('[data-role="snapshots-list"]');
    if (!list) {
      return true;
    }
    try {
      const response = await fetch("api/v1/snapshots?limit=6");
      const payload = await response.json();
      if (!isActive()) {
        return false;
      }
      const items = Array.isArray(payload.items) ? payload.items : [];
      if (items.length === 0) {
        list.innerHTML = "<li>No snapshots captured yet.</li>";
        return true;
      }
      list.innerHTML = items
        .map((item) => {
          const id = escapeHtml(item.id || "n/a");
          const label = escapeHtml(item.label || "snapshot");
          const at = escapeHtml(item.captured_at || "n/a");
          return `<li><span class="pill">snap</span> <a href="#" class="snapshot-view-link" data-snapshot-id="${id}"><strong>${id}</strong></a> <span class="muted-inline">${label} ${at}</span></li>`;
        })
        .join("");
      list.querySelectorAll(".snapshot-view-link").forEach((link) => {
        link.addEventListener("click", (e) => {
          e.preventDefault();
          this.viewSnapshot(link.dataset.snapshotId);
        });
      });

      const fromInput = this.querySelector('[data-role="snapshot-diff-from"]');
      const toInput = this.querySelector('[data-role="snapshot-diff-to"]');
      if (toInput && !String(toInput.value || "").trim() && items[0]?.id) {
        toInput.value = String(items[0].id);
      }
      if (fromInput && !String(fromInput.value || "").trim() && items[1]?.id) {
        fromInput.value = String(items[1].id);
      }
    } catch (err) {
      if (!isActive()) {
        return false;
      }
      list.innerHTML = "<li>Snapshot list query failed.</li>";
      console.error("snapshot query failed", err);
    }
    return true;
  }

  async viewSnapshot(id) {
    const list = this.querySelector('[data-role="snapshots-list"]');
    if (!list) {
      return;
    }
    if (this._snapshotViewPending) {
      return;
    }
    const existing = list.querySelector(`[data-snapshot-content="${id}"]`);
    if (existing) {
      existing.remove();
      return;
    }
    this._snapshotViewPending = true;
    try {
      const response = await fetch(`api/v1/snapshots/view?id=${encodeURIComponent(id)}`);
      if (!response.ok) {
        return;
      }
      const snapshot = await response.json();
      if (list.querySelector(`[data-snapshot-content="${id}"]`)) {
        return;
      }
      const link = list.querySelector(`[data-snapshot-id="${id}"]`);
      if (!link) {
        return;
      }
      const li = link.closest("li");
      if (!li) {
        return;
      }
      const detail = document.createElement("li");
      detail.setAttribute("data-snapshot-content", id);
      detail.innerHTML = `<details open><summary>Snapshot ${escapeHtml(id)} payload</summary><pre style="max-height:300px;overflow:auto;font-size:0.85em">${escapeHtml(JSON.stringify(snapshot.payload, null, 2))}</pre></details>`;
      li.after(detail);
    } catch (err) {
      console.error("snapshot view failed", err);
    } finally {
      this._snapshotViewPending = false;
    }
  }

  async captureSnapshot() {
    const labelInput = this.querySelector('[data-role="snapshot-label"]');
    const streamStatus = this.querySelector('[data-role="stream-status"]');
    const label = labelInput ? String(labelInput.value || "").trim() : "";
    try {
      const query = new URLSearchParams();
      if (label.length > 0) {
        query.set("label", label);
      }
      const response = await fetch(`api/v1/snapshots/capture?${query.toString()}`);
      const payload = await response.json();
      if (streamStatus) {
        const snapID = payload.snapshot?.id || "unknown";
        streamStatus.textContent = `Snapshot captured: ${snapID}`;
      }
      await this.refreshSnapshots();
    } catch (err) {
      if (streamStatus) {
        streamStatus.textContent = "Snapshot capture failed";
      }
    }
  }

  async updateSnapshotRetention() {
    const retentionInput = this.querySelector('[data-role="snapshot-retention"]');
    const streamStatus = this.querySelector('[data-role="stream-status"]');
    if (!retentionInput) {
      return;
    }
    const value = String(retentionInput.value || "").trim();
    try {
      const response = await fetch(`api/v1/snapshots/retention?max_snapshots=${encodeURIComponent(value)}`);
      const payload = await response.json();
      if (streamStatus) {
        streamStatus.textContent = `Snapshot retention=${payload.max_snapshots}`;
      }
      await this.refreshSnapshots();
    } catch (err) {
      if (streamStatus) {
        streamStatus.textContent = "Snapshot retention update failed";
      }
    }
  }

  async runSnapshotDiff() {
    const list = this.querySelector('[data-role="snapshot-diff-list"]');
    const fromInput = this.querySelector('[data-role="snapshot-diff-from"]');
    const toInput = this.querySelector('[data-role="snapshot-diff-to"]');
    if (!list) {
      return;
    }
    try {
      const query = new URLSearchParams();
      query.set("limit", "12");
      const from = fromInput ? String(fromInput.value || "").trim() : "";
      const to = toInput ? String(toInput.value || "").trim() : "";
      if (from.length > 0) {
        query.set("from_id", from);
      }
      if (to.length > 0) {
        query.set("to_id", to);
      }
      const response = await fetch(`api/v1/snapshots/diff?${query.toString()}`);
      if (!response.ok) {
        list.innerHTML = `<li>Snapshot diff unavailable (${response.status}).</li>`;
        return;
      }
      const payload = await response.json();
      const items = Array.isArray(payload.items) ? payload.items : [];
      if (items.length === 0) {
        list.innerHTML = "<li>No diff changes detected.</li>";
        return;
      }
      list.innerHTML = items
        .map((item) => {
          const path = escapeHtml(item.path || "");
          const change = escapeHtml(item.change || "changed");
          const fromVal = escapeHtml(item.from || "");
          const toVal = escapeHtml(item.to || "");
          return `<li><span class="pill">${change}</span> <strong>${path}</strong> <span class="muted-inline">${fromVal} -> ${toVal}</span></li>`;
        })
        .join("");
    } catch (err) {
      list.innerHTML = "<li>Snapshot diff failed.</li>";
      console.error("snapshot diff failed", err);
    }
  }

  async refreshSessions(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    const sessionsList = this.querySelector('[data-role="sessions-list"]');
    if (!sessionsList) {
      return true;
    }
    try {
      const response = await fetch("api/v1/sessions?limit=8");
      const payload = await response.json();
      if (!isActive()) {
        return false;
      }
      const items = Array.isArray(payload.items) ? payload.items : [];
      if (items.length === 0) {
        sessionsList.innerHTML = "<li>No saved sessions.</li>";
        return true;
      }
      sessionsList.innerHTML = items
        .map((item) => {
          const id = escapeHtml(item.id || "n/a");
          const name = escapeHtml(item.name || "session");
          const updated = escapeHtml(item.updated_at || "");
          return `<li><span class="pill">sess</span> <strong>${id}</strong> <span class="muted-inline">${name} ${updated}</span></li>`;
        })
        .join("");
    } catch (err) {
      if (!isActive()) {
        return false;
      }
      sessionsList.innerHTML = "<li>Sessions query failed.</li>";
      console.error("sessions query failed", err);
    }
    return true;
  }

  async saveSession() {
    const nameInput = this.querySelector('[data-role="session-name"]');
    const streamStatus = this.querySelector('[data-role="stream-status"]');
    const searchInput = this.querySelector('[data-role="search-input"]');
    const timelineInput = this.querySelector('[data-role="timeline-correlation"]');
    const provenanceInput = this.querySelector('[data-role="provenance-correlation"]');
    const fromInput = this.querySelector('[data-role="snapshot-diff-from"]');
    const toInput = this.querySelector('[data-role="snapshot-diff-to"]');

    const query = new URLSearchParams();
    query.set("name", nameInput ? String(nameInput.value || "").trim() : "");
    query.set("search_query", searchInput ? String(searchInput.value || "").trim() : "");
    query.set("timeline_correlation", timelineInput ? String(timelineInput.value || "").trim() : "");
    query.set("provenance_correlation", provenanceInput ? String(provenanceInput.value || "").trim() : "");
    query.set("snapshot_from_id", fromInput ? String(fromInput.value || "").trim() : "");
    query.set("snapshot_to_id", toInput ? String(toInput.value || "").trim() : "");

    try {
      const response = await fetch(`api/v1/sessions/save?${query.toString()}`);
      const payload = await response.json();
      const id = payload.session?.id || "unknown";
      const loadInput = this.querySelector('[data-role="session-load-id"]');
      if (loadInput) {
        loadInput.value = id;
      }
      if (streamStatus) {
        streamStatus.textContent = `Session saved: ${id}`;
      }
      await this.refreshSessions();
    } catch (err) {
      if (streamStatus) {
        streamStatus.textContent = "Session save failed";
      }
    }
  }

  async loadSession() {
    const loadInput = this.querySelector('[data-role="session-load-id"]');
    const streamStatus = this.querySelector('[data-role="stream-status"]');
    const sessionID = loadInput ? String(loadInput.value || "").trim() : "";
    if (!sessionID) {
      if (streamStatus) {
        streamStatus.textContent = "Session id missing";
      }
      return;
    }
    try {
      const response = await fetch(`api/v1/sessions/load?id=${encodeURIComponent(sessionID)}`);
      if (!response.ok) {
        if (streamStatus) {
          streamStatus.textContent = `Session load failed (${response.status})`;
        }
        return;
      }
      const payload = await response.json();
      const state = payload.session?.state || {};
      const searchInput = this.querySelector('[data-role="search-input"]');
      const timelineInput = this.querySelector('[data-role="timeline-correlation"]');
      const provenanceInput = this.querySelector('[data-role="provenance-correlation"]');
      const fromInput = this.querySelector('[data-role="snapshot-diff-from"]');
      const toInput = this.querySelector('[data-role="snapshot-diff-to"]');
      if (searchInput) searchInput.value = state.search_query || "";
      if (timelineInput) timelineInput.value = state.timeline_correlation || "";
      if (provenanceInput) provenanceInput.value = state.provenance_correlation || "";
      if (fromInput) fromInput.value = state.snapshot_from_id || "";
      if (toInput) toInput.value = state.snapshot_to_id || "";

      this.scheduleSearch(searchInput ? searchInput.value : "");
      this.scheduleTimelineRefresh();
      this.scheduleProvenanceRefresh();
      this.runSnapshotDiff();

      if (streamStatus) {
        streamStatus.textContent = `Session loaded: ${sessionID}`;
      }
    } catch (err) {
      if (streamStatus) {
        streamStatus.textContent = "Session load failed";
      }
    }
  }

  async generateIssueDraft() {
    const titleInput = this.querySelector('[data-role="issue-title"]');
    const obsInput = this.querySelector('[data-role="issue-observation"]');
    const hypoInput = this.querySelector('[data-role="issue-hypothesis"]');
    const preview = this.querySelector('[data-role="issue-preview"]');
    try {
      const query = new URLSearchParams();
      query.set("title", titleInput ? String(titleInput.value || "").trim() : "");
      query.set("observation", obsInput ? String(obsInput.value || "").trim() : "");
      query.set("hypothesis", hypoInput ? String(hypoInput.value || "").trim() : "");
      const response = await fetch(`api/v1/issues/draft?${query.toString()}`);
      const payload = await response.json();
      if (preview) {
        preview.textContent = payload.markdown || "Draft generation failed";
      }
    } catch (err) {
      if (preview) {
        preview.textContent = "Draft generation failed";
      }
    }
  }

  async generateIssueExport() {
    const titleInput = this.querySelector('[data-role="issue-title"]');
    const preview = this.querySelector('[data-role="issue-preview"]');
    try {
      const query = new URLSearchParams();
      query.set("title", titleInput ? String(titleInput.value || "").trim() : "");
      const response = await fetch(`api/v1/issues/export?${query.toString()}`);
      const payload = await response.json();
      if (preview) {
        preview.textContent = JSON.stringify(payload, null, 2);
      }
    } catch (err) {
      if (preview) {
        preview.textContent = "Issue export failed";
      }
    }
  }

  scheduleSearch(rawQuery) {
    if (this.searchTimer) {
      clearTimeout(this.searchTimer);
    }
    this.searchTimer = setTimeout(() => {
      this.runSearch(rawQuery);
    }, 220);
  }

  async runSearch(rawQuery) {
    const listEl = this.querySelector('[data-role="search-list"]');
    if (!listEl) {
      return;
    }
    const query = String(rawQuery || "").trim();
    if (query.length < 2) {
      listEl.innerHTML = "<li>Type at least 2 characters.</li>";
      return;
    }
    try {
      const response = await fetch(`api/v1/search?q=${encodeURIComponent(query)}&limit=20`);
      const payload = await response.json();
      const items = Array.isArray(payload.items) ? payload.items : [];
      if (items.length === 0) {
        listEl.innerHTML = "<li>No matches.</li>";
        return;
      }
      listEl.innerHTML = items
        .map((item) => {
          const layer = escapeHtml(item.layer || "unknown");
          const title = escapeHtml(item.title || item.id || "item");
          const subtitle = item.subtitle ? ` <span class="muted-inline">${escapeHtml(item.subtitle)}</span>` : "";
          return `<li><span class="pill">${layer}</span> <strong>${title}</strong>${subtitle}</li>`;
        })
        .join("");
    } catch (err) {
      listEl.innerHTML = "<li>Search request failed.</li>";
      console.error("search failed", err);
    }
  }

  async loadRegistryPreview(listEl, lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    try {
      const { devices, resources, missing } = await this._readPortalDevices();
      if (!isActive()) {
        return false;
      }
      const notices = missing.map((text) => `<li>${escapeHtml(text)}</li>`).join("");
      if (devices.length === 0 && resources.length === 0) {
        listEl.innerHTML = notices || "<li>No devices discovered yet.</li>";
        return true;
      }
      const resourceRows = resources.map((resource) =>
        `<li><strong>${escapeHtml(resource.kind)}</strong> ${escapeHtml(resource.resource_id)}<span class="muted-inline"> asset=${escapeHtml(resource.asset_id)}</span></li>`);
      listEl.innerHTML = devices
        .map((item) => {
          const addrs = (Array.isArray(item.addresses) && item.addresses.length > 0) ? item.addresses : [item.address];
          const sorted = addrs.map(Number).sort((a, b) => a - b);
          let addrStr;
          if (sorted.length === 2 && sorted[1] - sorted[0] === 5) {
            addrStr = `0x${sorted[0].toString(16).padStart(2, "0")}(M) / 0x${sorted[1].toString(16).padStart(2, "0")}(S)`;
          } else {
            addrStr = sorted.map((a) => `0x${a.toString(16).padStart(2, "0")}`).join(" / ");
          }
          const label = escapeHtml(item.display_name || item.device_id || "unknown");
          const vendor = escapeHtml(item.manufacturer || "unknown");
          const role = item.role ? ` role=${escapeHtml(item.role)}` : "";
          const sw = item.software_version ? ` sw=${escapeHtml(item.software_version)}` : "";
          const hw = item.hardware_version ? ` hw=${escapeHtml(item.hardware_version)}` : "";
          return `<li><strong>${addrStr}</strong> ${vendor} ${label}<span class="muted-inline">${role}${sw}${hw}</span></li>`;
        })
        .concat(resourceRows)
        .join("") + notices;
    } catch (err) {
      if (!isActive()) {
        return false;
      }
      listEl.innerHTML = "<li>Registry preview unavailable.</li>";
      console.error("registry preview failed", err);
    }
    return true;
  }

  _showSemanticPager(at = this._semanticPage ?? 0, count = this._semanticPageCount ?? 1) {
    this._semanticPageCount = count;
    for (const [role, disabled] of [["semantic-previous", at === 0], ["semantic-next", at + 1 >= count]]) {
      const button = this.querySelector(`[data-role="${role}"]`);
      if (!button) continue;
      const focused = document.activeElement === button;
      button.hidden = count < 2;
      button.disabled = disabled;
      if (focused && (button.hidden || disabled)) this.querySelector('[data-role="semantic-refresh"]')?.focus();
    }
  }

  async loadSemanticPreview(listEl, lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort, page = this._semanticPage ?? 0) {
    const generation = (this._semanticRequestGeneration || 0) + 1;
    this._semanticRequestGeneration = generation;
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort) && this._semanticRequestGeneration === generation;
    const notice = this.querySelector('[data-role="semantic-notice"]');
    const announce = (text) => { if (notice) notice.textContent = text; };
    this._semanticRequestAbort?.abort();
    const request = beginPortalCatalogRequestAbort(lifecycleAbort);
    this._semanticRequestAbort = request;
    listEl.setAttribute?.("aria-busy", "true");
    announce(`Loading semantic contributions.${this._semanticHasValid ? " Showing historical last valid contributions." : ""} Live updates unavailable; use Refresh.`);
    let conflict = false;
    try {
      const unavailable = this._portalRead?.unavailable_operations;
      if (!Array.isArray(unavailable) || this._portalRead.snapshot_operation !== "semantic_snapshot" ||
          unavailable.includes("semantic_snapshot") || unavailable.includes("PortalCatalogV1") ||
          !semanticEndpoint(this._portalCatalogEndpoint) || !semanticEndpoint(this._semanticGraphqlEndpoint)) throw new Error("operation unavailable");
      const read = async (endpoint, body, limit = Infinity) => {
        const response = await fetch(endpoint, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body), signal: request.controller.signal });
        if (!response.ok) throw new Error("read failed");
        const payload = await response.json();
        if (payload.errors) {
          conflict = conflict || (Array.isArray(payload.errors) && payload.errors.some((error) =>
            ["CONFLICT", "RESOURCE_EXHAUSTED"].includes(error?.extensions?.code)));
          throw new Error("GraphQL read failed");
        }
        if (limit !== Infinity && new TextEncoder().encode(JSON.stringify(payload)).length > limit) { conflict = true; throw new Error("read limit"); }
        return payload.data;
      };
      for (let attempt = 0; attempt < 3; attempt++) {
        // Each row of the catalog repeats the records of its whole asset, so the
        // read limit applies to the shared read of the shown assets alone.
        const catalog = (await read(this._portalCatalogEndpoint, { operationName: "PortalCatalogV1", variables: {} }))?.portalCatalogV1;
        if (!isActive()) return false;
        if (!validatePortalCatalog(catalog)) throw new Error("invalid catalog");
        const size = this._semanticPageCards ?? PORTAL_SEMANTIC_PAGE_CARDS;
        const { shown } = semanticCardPage(catalog.resources, page, size);
        const ids = [...new Set(shown.map((resource) => resource.source.asset_id))];
        if (ids.length > 32) { conflict = true; throw new Error("asset bound"); }
        const assets = ids.length ? (await read(this._semanticGraphqlEndpoint, { operationName: "PortalSemanticContributions", query: PORTAL_SEMANTIC_QUERY, variables: { asset_ids: ids } }, PORTAL_SEMANTIC_MAX_BYTES))?.semantic_snapshot?.assets : [];
        if (!isActive()) return false;
        if (!Array.isArray(assets) || assets.length !== ids.length || new Set(assets.map((asset) => asset?.asset_id)).size !== ids.length || assets.some((asset) => !ids.includes(asset?.asset_id) || !Array.isArray(asset.selections))) throw new Error("invalid shared read");
        for (const asset of assets) {
          if (asset.unavailable_reason) {
            if (!["asset_unknown", "snapshot_unavailable", "source_unavailable", "publication_withheld"].some((reason) => asset.unavailable_reason === `semantic.read.reason.${reason}`) ||
                asset.snapshot != null || asset.evaluation != null || asset.projection != null || asset.selections.length) throw new Error("invalid unavailable asset");
          } else if (!Array.isArray(asset.snapshot?.facts) || !Array.isArray(asset.evaluation?.facts) || !Array.isArray(asset.projection?.dispositions)) throw new Error("incomplete shared read");
        }
        const mismatch = shown.some((resource) => {
          const asset = assets.find((asset) => asset.asset_id === resource.source.asset_id);
          return !asset.unavailable_reason && !semanticSourceMatches(resource, asset);
        });
        if (mismatch) {
          announce(`Inconsistent semantic source; refreshing.${this._semanticHasValid ? " Showing historical last valid contributions." : ""}`);
          continue;
        }
        const undecided = undecidedLenses(catalog, shown);
        let lensMembers = new Map();
        if (undecided.size) {
          try {
            const elements = await readPortalGraph(this._semanticGraphqlEndpoint, "semantic_element_catalog", {}, request.controller.signal);
            lensMembers = await readUndecidedMembers(this._semanticGraphqlEndpoint, elements, undecided, shown, request.controller.signal, attempt < 2);
          } catch (error) {
            if (!isActive()) return false;
            if (request.controller.signal.aborted) throw error;
            // The host may have moved to another cut. Read again, and then leave
            // out the groups of a lens that cannot be read, as the host does.
            if (attempt < 2) continue;
          }
          if (!isActive()) return false;
        }
        const part = renderSemanticCardPage(catalog.resources, page, size, (cards) => semanticContributionCards(catalog, assets, undefined, cards, lensMembers));
        const { at, count, label } = part;
        listEl.innerHTML = part.cards;
        this._semanticPage = at;
        this._semanticPageCards = part.size;
        this._showSemanticPager(at, count);
        if (part.unavailable) {
          // The notice replaced the last valid cards.
          this._semanticHasValid &&= false;
          announce(`Semantic contribution unavailable. Its card exceeds the display limit. ${label} Live updates unavailable; use Refresh.`);
          return false;
        }
        this._semanticHasValid = true;
        announce(`Semantic contributions loaded.${count > 1 ? ` ${label}` : ""} Live updates unavailable; use Refresh.`);
        return true;
      }
      conflict = true;
      throw new Error("generation conflict");
    } catch {
      if (!isActive()) return false;
      if (conflict) this._semanticHasValid = false;
      const message = conflict ? "Semantic generation conflict or read limit. Values withheld." : request.timedOut ? "Semantic refresh timed out." : "Semantic refresh failed or unavailable.";
      announce(`${message}${this._semanticHasValid ? " Showing historical last valid contributions." : ""}`);
      if (!this._semanticHasValid || conflict) listEl.innerHTML = `<li>${escapeHtml(message)}</li>`;
      return false;
    } finally {
      request.cleanup();
      if (this._semanticRequestAbort === request) {
        this._semanticRequestAbort = undefined;
        listEl.setAttribute?.("aria-busy", "false");
      }
    }
  }

  async refreshAdapterInfo() {
    const identityBody = this.querySelector('[data-role="adapter-identity-body"]');
    const telemetryBody = this.querySelector('[data-role="adapter-telemetry-body"]');
    const statusEl = this.querySelector('[data-role="adapter-refresh-status"]');
    try {
      let keys = [];
      try {
        this._nativeMethodKeys = undefined;
        await this._nativeMethodKey("query.adapter_hardware_info", undefined, "attribute");
        keys = this._nativeAttributeKeys.get("query.adapter_hardware_info");
      } catch (err) {
        if (err.message !== NO_HOSTED_DRIVER) throw err;
      }
      const reads = await Promise.allSettled(keys.map((key) => this._readNativeKey(key)));
      const records = reads.flatMap((read, i) => read.status === "fulfilled" && read.value
        ? [{ driver: `${keys[i].namespace}/${keys[i].instance}`, info: read.value }] : []);
      const failed = reads.find((read) => read.status === "rejected");
      if (records.length === 0) {
        if (failed) throw failed.reason;
        if (identityBody) {
          identityBody.innerHTML = `<tr><td colspan="2">Adapter info not available (INFO protocol not supported or adapter not connected).</td></tr>`;
        }
        if (telemetryBody) {
          telemetryBody.innerHTML = `<tr><td colspan="2">No telemetry data.</td></tr>`;
        }
        if (statusEl) {
          statusEl.textContent = `Last refresh: ${new Date().toLocaleTimeString()} (no data)`;
        }
        return;
      }
      const headings = records.length > 1;
      const heading = (driver) => headings ? `<tr><th colspan="2">${escapeHtml(driver)}</th></tr>` : "";
      if (identityBody) identityBody.innerHTML = records.map(({ driver, info }) => {
        const rows = [];
        rows.push(this.adapterRow("Firmware Version", info.firmware_version || "n/a"));
        if (info.firmware_checksum) {
          rows.push(this.adapterRow("Firmware Checksum", info.firmware_checksum));
        }
        if (info.bootloader_version) {
          rows.push(this.adapterRow("Bootloader Version", info.bootloader_version));
        }
        if (info.bootloader_checksum) {
          rows.push(this.adapterRow("Bootloader Checksum", info.bootloader_checksum));
        }
        if (info.hardware_id) {
          rows.push(this.adapterRow("Hardware ID", info.hardware_id));
        }
        if (info.hardware_config) {
          rows.push(this.adapterRow("Hardware Config", info.hardware_config));
        }
        const connectionType = info.is_wifi
          ? "WiFi"
          : info.is_ethernet
            ? "Ethernet"
            : info.info_supported === false
              ? "Unsupported/Unknown"
              : "Serial";
        rows.push(this.adapterRow("Connection Type", connectionType));
        if (info.jumper_flags && info.jumper_flags.length > 0) {
          rows.push(this.adapterRow("Jumper Flags", info.jumper_flags.join(", ")));
        }
        if (info.features != null) {
          rows.push(this.adapterRow("Features", formatAdapterByte(info.features)));
        }
        if (info.jumpers != null) {
          rows.push(this.adapterRow("Jumpers", formatAdapterByte(info.jumpers)));
        }
        rows.push(this.adapterRow("INFO Supported", info.info_supported ? "Yes" : "No"));
        if (info.version_response_len != null) {
          rows.push(this.adapterRow("Version Response Length", String(info.version_response_len)));
        }
        return heading(driver) + rows.join("");
      }).join("");
      if (telemetryBody) telemetryBody.innerHTML = records.map(({ driver, info }) => {
        const rows = [];
        if (info.temperature_c != null) {
          rows.push(this.adapterRow("Temperature", formatTemperature(info.temperature_c)));
        }
        if (info.supply_voltage_mv != null) {
          rows.push(this.adapterRow("Supply Voltage", `${info.supply_voltage_mv} mV`));
        }
        if (info.bus_voltage_max_dv != null) {
          rows.push(this.adapterRow("Bus Voltage Max", `${formatFixed(info.bus_voltage_max_dv * 0.1, 1)} V`));
        }
        if (info.bus_voltage_min_dv != null) {
          rows.push(this.adapterRow("Bus Voltage Min", `${formatFixed(info.bus_voltage_min_dv * 0.1, 1)} V`));
        }
        if (info.reset_cause != null) {
          rows.push(this.adapterRow("Reset Cause", escapeHtml(info.reset_cause)));
        }
        if (info.reset_cause_code != null) {
          rows.push(this.adapterRow("Reset Cause Code", formatAdapterByte(info.reset_cause_code)));
        }
        if (info.restart_count != null) {
          rows.push(this.adapterRow("Restart Count", String(info.restart_count)));
        }
        if (info.wifi_rssi_dbm != null) {
          rows.push(this.adapterRow("WiFi RSSI", `${info.wifi_rssi_dbm} dBm`));
        }
        if (rows.length === 0) {
          rows.push(`<tr><td colspan="2">No telemetry data available yet.</td></tr>`);
        }
        return heading(driver) + rows.join("");
      }).join("");
      if (statusEl) {
        const parts = records.flatMap(({ driver, info }) => {
          const label = headings ? `${driver} ` : "";
          const times = [];
          if (info.last_identity_query) times.push(`${label}identity: ${new Date(info.last_identity_query).toLocaleTimeString()}`);
          if (info.last_telemetry_query) times.push(`${label}telemetry: ${new Date(info.last_telemetry_query).toLocaleTimeString()}`);
          return times;
        });
        if (failed) parts.push("Some adapter reads failed.");
        statusEl.textContent = `Last refresh: ${new Date().toLocaleTimeString()}${parts.length > 0 ? ` (${parts.join(", ")})` : ""}`;
      }
    } catch (err) {
      console.error("adapter info refresh failed", err);
      if (statusEl) {
        statusEl.textContent = `Last refresh: ${new Date().toLocaleTimeString()} (error)`;
      }
    }
  }

  adapterRow(label, value) {
    return `<tr><td><strong>${escapeHtml(label)}</strong></td><td>${escapeHtml(value)}</td></tr>`;
  }

  async loadProjectionPreview(listEl, lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    const gridEl = this.querySelector('[data-role="projection-uml-grid"]');
    const controls = this.querySelector('[data-role="projection-controls"]');
    try {
      const { devices, resources, missing } = await this._readPortalDevices();
      if (!isActive()) {
        return false;
      }
      const items = devices;
      this.projectionDevices = items;
      this.projectionResources = resources.filter((resource) => resource.planes?.length);
	  // The B503 pane can be opened before projection discovery completes. Its
	  // canonical capability result remains authoritative. Refresh only the
	  // picker: replacing the pane would detach an active tab's result node
	  // while its already-issued request can still resolve.
	  if (this._activeSectionTarget === "section-vaillant-b503" && typeof this._vaillantB503CapabilityReason === "string") {
		this._refreshVaillantB503TargetPicker();
	  }
      const notices = missing.map((text) => `<li>${escapeHtml(text)}</li>`).join("");
      if (items.length === 0 && this.projectionResources.length === 0) {
        listEl.innerHTML = notices || "<li>No projection graphs available from the hosted drivers.</li>";
        if (controls) {
          controls.classList.add("disabled");
        }
        if (gridEl) {
          gridEl.innerHTML = `<p class="projection-empty">Projection graph unavailable. No device projections published yet.</p>`;
        }
        return true;
      }
      listEl.innerHTML = items
        .map((item) => {
          const nonEmpty = projectionPlanes(item);
          const label = item.display_name || item.device_id || formatAddress(item.address);
          const planes = nonEmpty.map((p) => p.plane).filter(Boolean).join(", ");
          return `<li><strong>${escapeHtml(label)}</strong> <span class="muted-inline">addr=${escapeHtml(formatAddress(item.address))} planes=${nonEmpty.length}${planes ? ` (${escapeHtml(planes)})` : ""}</span></li>`;
        })
        .concat(this.projectionResources.map((resource) =>
          `<li><strong>${escapeHtml(resource.kind)}</strong> ${escapeHtml(resource.resource_id)} <span class="muted-inline">planes=${resource.planes.length} (${escapeHtml(resource.planes.join(", "))})</span></li>`))
        .join("") + notices;
      this.populateProjectionDeviceOptions();
      if (controls) {
        controls.classList.remove("disabled");
      }
      if (!(await this.loadAllProjectionPlanes(lifecycleToken, lifecycleAbort))) {
        return false;
      }
    } catch (err) {
      if (!isActive()) {
        return false;
      }
      listEl.innerHTML = "<li>Projection preview unavailable.</li>";
      if (gridEl) {
        gridEl.innerHTML = `<p class="projection-empty">Projection preview request failed.</p>`;
      }
      console.error("projection preview failed", err);
    }
    return true;
  }

  populateProjectionDeviceOptions() {
    const deviceSelect = this.querySelector('[data-role="projection-device-select"]');
    if (!deviceSelect) {
      return;
    }
    const items = Array.isArray(this.projectionDevices) ? this.projectionDevices : [];
    const resources = this.projectionResources ?? [];
    if (items.length === 0 && resources.length === 0) {
      deviceSelect.innerHTML = "<option value=\"\">No devices</option>";
      deviceSelect.disabled = true;
      return;
    }
    deviceSelect.disabled = false;
    deviceSelect.innerHTML = items
      .map((item) => {
        const label = item.display_name || item.device_id || formatAddress(item.address);
        return `<option value="${escapeHtml(projectionDeviceKey(item, items))}">${escapeHtml(`${label} (${formatAddress(item.address)})`)}</option>`;
      })
      .concat(resources.map((resource) =>
        `<option value="${escapeHtml(resource.resource_id)}">${escapeHtml(`${resource.kind} (${resource.resource_id})`)}</option>`))
      .join("");
  }

  async loadAllProjectionPlanes(lifecycleToken = this.bootstrapLifecycleToken, lifecycleAbort = this.bootstrapLifecycleAbort) {
    // Every invocation owns one projection-load generation. Device selection can
    // return A -> B -> A while an earlier A capability request is pending; the
    // address alone is therefore not enough to identify the latest render.
    const loadGeneration = (this._projectionLoadGeneration || 0) + 1;
    this._projectionLoadGeneration = loadGeneration;
    const isActive = () => this.isActiveBootstrapLifecycle(lifecycleToken, lifecycleAbort);
    const isCurrent = () => isActive() && loadGeneration === (this._projectionLoadGeneration || 0);
    const gridEl = this.querySelector('[data-role="projection-uml-grid"]');
    const deviceSelect = this.querySelector('[data-role="projection-device-select"]');
    if (!gridEl || !deviceSelect) {
      return true;
    }
    const addressRaw = String(deviceSelect.value || "").trim();
    if (!addressRaw) {
      gridEl.innerHTML = `<p class="projection-empty">Select a device to view projection planes.</p>`;
      return true;
    }
    const items = Array.isArray(this.projectionDevices) ? this.projectionDevices : [];
    const device = items.find((item) => projectionDeviceKey(item, items) === addressRaw) || null;
    const resource = (this.projectionResources ?? []).find((row) => row.resource_id === addressRaw);
    if (!device && resource) {
      return this.loadResourceProjection(gridEl, resource, isCurrent);
    }
    if (!device) {
      gridEl.innerHTML = `<p class="projection-empty">Device not found.</p>`;
      return true;
    }
    const nonEmpty = projectionPlanes(device);
    if (nonEmpty.length === 0) {
      gridEl.innerHTML = `<p class="projection-empty">No non-empty projection planes for this device.</p>`;
	  // Capability cards are optional decoration. A stalled B503 probe must not
	  // hold the projection preview or the broader bootstrap lifecycle hostage.
	  if (device.errorTarget !== false) void this.renderVaillantB503ProjectionCard(gridEl, Number(device.address), loadGeneration);
	  return isCurrent();
    }
    this.renderProjectionUML(gridEl, device, nonEmpty.map((p) => ({ plane: p.plane, graph: p })));
    if (device.errorTarget !== false) void this.renderVaillantB503ProjectionCard(gridEl, Number(device.address), loadGeneration);
    return true;
  }

  // Shows the relations of one graph resource, one box for each of its planes.
  async loadResourceProjection(gridEl, resource, isCurrent) {
    const endpoint = this._semanticGraphqlEndpoint;
    gridEl.innerHTML = `<p class="projection-empty">Loading ${resource.planes.length} plane(s)...</p>`;
    try {
      const catalog = await readPortalGraph(endpoint, "semantic_element_catalog", {});
      const read = (field, args) => readPortalGraph(endpoint, field, args);
      const result = await readPortalGraphView(read, catalog, "resource", resource.resource_id);
      if (!isCurrent()) {
        return false;
      }
      // The walk also returns relations between other resources.
      const own = result.relations.filter((relation) => relation.from === resource.resource_id || relation.to === resource.resource_id);
      const boxes = [...resourceRelationsByPlane(catalog, own)]
        .filter(([, relations]) => relations.length)
        .map(([plane, relations]) => `<div class="uml-box">
        <div class="uml-header">\u00AB${escapeHtml(plane)}\u00BB</div>
        <ul class="uml-body">${relations.map((relation) => `<li class="uml-method">${escapeHtml(`${relation.definition.id}: ${relation.from} \u2192 ${relation.to}`)}</li>`).join("")}</ul>
      </div>`)
        .join("");
      gridEl.innerHTML = `<div class="projection-uml-meta">
      <span class="pill">${escapeHtml(resource.kind)}</span>
      <span class="muted-inline">${escapeHtml(resource.resource_id)}</span>
    </div>${boxes ? `<div class="uml-grid">${boxes}</div>` : `<p class="projection-empty">No relations for this resource.</p>`}`;
    } catch (err) {
      if (!isCurrent()) {
        return false;
      }
      gridEl.innerHTML = `<p class="projection-empty">Projection graph request failed.</p>`;
      console.error("resource projection failed", err);
    }
    return true;
  }

  renderProjectionUML(target, device, planeResults) {
    if (!target) {
      return;
    }
    if (planeResults.length === 0) {
      target.innerHTML = `<p class="projection-empty">No projection data returned.</p>`;
      return;
    }
    const label = device.display_name || device.device_id || formatAddress(device.address);
    const metaHtml = `<div class="projection-uml-meta">
      <span class="pill">${escapeHtml(label)}</span>
      <span class="muted-inline">addr=${escapeHtml(formatAddress(device.address))}</span>
      <span class="muted-inline">${planeResults.length} plane(s)</span>
    </div>`;

    const boxesHtml = planeResults.map((result) => {
      const nodes = Array.isArray(result.graph?.nodes) ? result.graph.nodes : [];
      const methods = [];
      for (const node of nodes) {
        const pathText = String(node.path || node.canonical_path || node.id || "");
        const segments = pathText.split("/").filter(Boolean);
        if (segments.length === 0) continue;
        const last = segments[segments.length - 1];
        const atIndex = last.indexOf("@");
        if (atIndex < 0) continue;
        const kind = last.substring(0, atIndex);
        const name = last.substring(atIndex + 1);
        if (kind === "device" || kind === "addr") continue;
        methods.push({ kind, name });
      }
      // A plane whose nodes name no members is shown by its edges.
      const labels = new Map(nodes.map((node) => [node.id, node.path || node.canonical_path || node.id]));
      const relationsHtml = methods.length ? "" : (result.graph?.edges ?? [])
        .map((edge) => `<li class="uml-method">${escapeHtml(`${labels.get(edge.from) ?? edge.from} \u2192 ${labels.get(edge.to) ?? edge.to}`)}</li>`)
        .join("");
      if (methods.length === 0 && !relationsHtml) return "";
      const methodsHtml = methods
        .map((m) => {
          const prefix = m.kind === "register"
            ? `<span class="uml-method-prefix">register</span>`
            : `<span class="uml-method-prefix">+</span>`;
          return `<li class="uml-method">${prefix}${escapeHtml(m.name)}</li>`;
        })
        .join("");
      return `<div class="uml-box">
        <div class="uml-header">\u00AB${escapeHtml(result.plane)}\u00BB</div>
        <ul class="uml-body">${methodsHtml}${relationsHtml}</ul>
      </div>`;
    }).filter(Boolean).join("");

    target.innerHTML = `${metaHtml}<div class="uml-grid">${boxesHtml}</div>`;
  }

  async renderVaillantB503ProjectionCard(gridEl, target_address, loadGeneration = this._projectionLoadGeneration || 0) {
    if (!gridEl || !Number.isInteger(target_address)) return;
    const epoch = this._vaillantB503Epoch || 0;
    try {
      const env = await this._callNativeMethod(TARGET_CHECK_METHOD, { target_address });
      // Projection selection may have changed while this request was in flight.
      const value = this.querySelector('[data-role="projection-device-select"]')?.value;
      const listed = this.projectionDevices ?? [];
      const chosen = listed.find((item) => projectionDeviceKey(item, listed) === value);
      const selected = Number(chosen ? chosen.address : value);
      if (loadGeneration !== (this._projectionLoadGeneration || 0) || epoch !== (this._vaillantB503Epoch || 0) || selected !== target_address || env?.data?.vaillant_b503?.reason !== "AVAILABLE") return;
      const card = document.createElement ? document.createElement("button") : null;
      if (!card) return;
      card.type = "button";
      card.className = "uml-box";
      card.setAttribute("data-role", "projection-b503-card");
      card.setAttribute("data-testid", "b503-projection-card");
      card.setAttribute("aria-label", "Open Vaillant B503 diagnostics");
      card.textContent = "Vaillant B503: errors, service-current, service-history, live-monitor";
      card.addEventListener("click", () => {
        if (loadGeneration !== (this._projectionLoadGeneration || 0)) return;
        void this.openVaillantB503ProjectionTarget(target_address);
      });
      const grid = gridEl.querySelector?.(".uml-grid");
      if (grid?.append) {
        grid.append(card);
      } else if (gridEl.append) {
        gridEl.append(card);
      }
    } catch {
      // Projection remains truthful without a B503 card when capability cannot
      // be established. The card never manufactures native support.
    }
  }

  // --- Explorer ---

  bindExplorerEvents() {
    const kindSelect = this.querySelector('[data-role="explorer-kind"]');
    const scanButton = this.querySelector('[data-role="explorer-scan"]');
    const cancelButton = this.querySelector('[data-role="explorer-cancel"]');
    const quickReadButton = this.querySelector('[data-role="explorer-quick-read"]');
    const typeSelect = this.querySelector('[data-role="explorer-type-select"]');
    if (kindSelect) {
      kindSelect.addEventListener("change", () => {
        const b524Opts = this.querySelector('[data-role="explorer-b524-opts"]');
        const b509Opts = this.querySelector('[data-role="explorer-b509-opts"]');
        const opcodeSelect = this.querySelector('[data-role="explorer-opcode"]');
        const quickDiv = this.querySelector('[data-role="explorer-quick"]');
        if (kindSelect.value === "b509") {
          if (b524Opts) b524Opts.style.display = "none";
          if (b509Opts) b509Opts.style.display = "";
          if (opcodeSelect) opcodeSelect.style.display = "none";
          if (quickDiv) quickDiv.style.display = "none";
        } else {
          if (b524Opts) b524Opts.style.display = "";
          if (b509Opts) b509Opts.style.display = "none";
          if (opcodeSelect) opcodeSelect.style.display = "";
          if (quickDiv) quickDiv.style.display = "";
        }
      });
    }
    if (scanButton) {
      scanButton.addEventListener("click", () => {
        this.startExplorerScan();
      });
    }
    if (cancelButton) {
      cancelButton.addEventListener("click", () => {
        this.cancelExplorerScan();
      });
    }
    if (quickReadButton) {
      quickReadButton.addEventListener("click", () => {
        this.explorerQuickRead();
      });
    }
    if (typeSelect) {
      typeSelect.addEventListener("change", () => {
        this.recastExplorerResults();
      });
    }
    const scanIDButton = this.querySelector('[data-role="explorer-b509-scanid"]');
    if (scanIDButton) {
      scanIDButton.addEventListener("click", () => {
        this.explorerReadSerial();
      });
    }
  }

  async initExplorer() {
    const deviceSelect = this.querySelector('[data-role="explorer-device"]');
    if (!deviceSelect) return;
    const kindSelect = this.querySelector('[data-role="explorer-kind"]');
    const quickDiv = this.querySelector('[data-role="explorer-quick"]');
    if (quickDiv) quickDiv.style.display = kindSelect?.value === "b509" ? "none" : "";
    try {
      const listed = await this._readNativeAttribute("query.devices");
      const devices = Array.isArray(listed) ? listed : [];
      const selected = deviceSelect.value;
      deviceSelect.innerHTML = '<option value="">Select device...</option>' +
        devices.map((d) => {
          const addr = formatAddress(d.address);
          const name = escapeHtml(d.display_name || d.device_id || "unknown");
          return `<option value="${escapeHtml(String(d.address))}">${addr} ${name}</option>`;
        }).join("");
      if (selected) deviceSelect.value = selected;
    } catch (err) {
      console.error("explorer: failed to load devices", err);
    }
  }

  async startExplorerScan() {
    const deviceSelect = this.querySelector('[data-role="explorer-device"]');
    const kindSelect = this.querySelector('[data-role="explorer-kind"]');
    const opcodeSelect = this.querySelector('[data-role="explorer-opcode"]');
    const statusEl = this.querySelector('[data-role="explorer-status"]');
    const scanButton = this.querySelector('[data-role="explorer-scan"]');
    const cancelButton = this.querySelector('[data-role="explorer-cancel"]');
    if (!deviceSelect || !deviceSelect.value) {
      if (statusEl) statusEl.textContent = "Select a device first";
      return;
    }
    // Clear stale state from previous scan.
    this.stopExplorerFollow();
    this._explorerScan = undefined;
    this._explorerResults = [];
    const groupsDiv = this.querySelector('[data-role="explorer-groups"]');
    const resultsDiv = this.querySelector('[data-role="explorer-results"]');
    const progressDiv = this.querySelector('[data-role="explorer-progress"]');
    if (groupsDiv) groupsDiv.style.display = "none";
    if (resultsDiv) resultsDiv.style.display = "none";
    if (progressDiv) progressDiv.style.display = "none";
    const kind = kindSelect ? kindSelect.value : "b524";
    const body = {
      kind: kind,
      target: parseInt(deviceSelect.value, 10),
    };
    if (kind === "b524") {
      const gMinRaw = this.querySelector('[data-role="explorer-group-min"]')?.value || "0";
      const gMaxRaw = this.querySelector('[data-role="explorer-group-max"]')?.value || "10";
      const iMaxRaw = this.querySelector('[data-role="explorer-instance-max"]')?.value || "a";
      const rMaxRaw = this.querySelector('[data-role="explorer-register-max"]')?.value || "20";
      if (!isValidHex(gMinRaw, 2) || !isValidHex(gMaxRaw, 2) || !isValidHex(iMaxRaw, 2) || !isValidHex(rMaxRaw, 4)) {
        if (statusEl) statusEl.textContent = "Invalid hex value in scan parameters";
        return;
      }
      body.opcode = parseInt(opcodeSelect ? opcodeSelect.value : "02", 16);
      body.group_min = parseInt(gMinRaw, 16);
      body.group_max = parseInt(gMaxRaw, 16);
      body.instance_max = parseInt(iMaxRaw, 16);
      body.register_max = parseInt(rMaxRaw, 16);
    } else {
      const b509OpcodeSelect = this.querySelector('[data-role="explorer-b509-opcode"]');
      body.opcode = parseInt(b509OpcodeSelect ? b509OpcodeSelect.value : "0d", 16);
      const bMinRaw = this.querySelector('[data-role="explorer-b509-min"]')?.value || "0";
      const bMaxRaw = this.querySelector('[data-role="explorer-b509-max"]')?.value || "ff";
      if (!isValidHex(bMinRaw, 4) || !isValidHex(bMaxRaw, 4)) {
        if (statusEl) statusEl.textContent = "Invalid hex value in address range";
        return;
      }
      body.b509_addr_min = parseInt(bMinRaw, 16);
      body.b509_addr_max = parseInt(bMaxRaw, 16);
    }
    try {
      if (scanButton) scanButton.disabled = true;
      if (cancelButton) cancelButton.disabled = false;
      if (statusEl) statusEl.textContent = "Starting scan...";
      const reply = await this._callNativeMethod("explorer_scan_start", body);
      if (reply.errors) {
        this.failExplorerScan(`Error: ${nativeFailure(reply)}`);
        return;
      }
      await this.followExplorerScan();
    } catch (err) {
      this.failExplorerScan(`Error: ${err.message}`);
    }
  }

  async cancelExplorerScan() {
    const statusEl = this.querySelector('[data-role="explorer-status"]');
    try {
      const reply = await this._callNativeMethod("explorer_scan_cancel", {});
      if (statusEl) statusEl.textContent = reply.errors ? `Cancel error: ${nativeFailure(reply)}` : "Cancelled";
    } catch (err) {
      if (statusEl) statusEl.textContent = `Cancel error: ${err.message}`;
    }
  }

  // Follows the scan through the driver's progress stream: first the scan as the
  // driver holds it, then one event for each change.
  async followExplorerScan() {
    this.stopExplorerFollow();
    const follow = {};
    this._explorerFollow = follow;
    const key = await this._nativeMethodKey("explorer_scan_progress", undefined, "stream");
    if (this._explorerFollow !== follow) return;
    const endpoint = bootstrapEndpoint(this._subscriptionEndpoint);
    if (!endpoint) throw new Error("subscription endpoint unavailable");
    if (!/^[a-z][a-z0-9_]*$/.test(key.namespace)) throw new Error("namespace has no GraphQL name");
    const field = `${key.namespace}_subscribe`;
    const params = new URLSearchParams({
      sse: "1",
      query: `subscription NativeStream($key: member_key_input!) { ${field}(key: $key) { native } }`,
      variables: JSON.stringify({ key }),
    });
    const source = new EventSource(`${endpoint}?${params.toString()}`);
    follow.source = source;
    const current = () => this._explorerFollow === follow;
    source.addEventListener("next", (message) => {
      if (!current()) return;
      try {
        const result = JSON.parse(message.data);
        const native = result?.data?.[field]?.native;
        if (typeof native !== "string") throw new Error(result?.errors?.[0]?.message || "stream returned no event");
        this.applyExplorerEvent(decodeNativeJSON(native));
      } catch (err) {
        this.failExplorerScan(`Error: ${err.message}`);
      }
    });
    source.addEventListener("complete", () => {
      if (current()) this.failExplorerScan("Progress stream ended");
    });
    source.addEventListener("error", () => {
      if (!current()) return;
      // A closed source does not reconnect; an open one repeats the retained scan.
      if (source.readyState === 2) {
        this.failExplorerScan("Progress stream failed (gateway unreachable)");
        return;
      }
      const statusEl = this.querySelector('[data-role="explorer-status"]');
      if (statusEl) statusEl.textContent = "Progress stream interrupted, reconnecting...";
    });
  }

  stopExplorerFollow() {
    this._explorerFollow?.source?.close();
    this._explorerFollow = undefined;
  }

  failExplorerScan(message) {
    this.stopExplorerFollow();
    const statusEl = this.querySelector('[data-role="explorer-status"]');
    const scanButton = this.querySelector('[data-role="explorer-scan"]');
    const cancelButton = this.querySelector('[data-role="explorer-cancel"]');
    if (statusEl) statusEl.textContent = message;
    if (scanButton) scanButton.disabled = false;
    if (cancelButton) cancelButton.disabled = true;
  }

  clearExplorer() {
    this.failExplorerScan("Ready");
    this._explorerScan = undefined;
    this._explorerResults = [];
    for (const role of ["explorer-progress", "explorer-groups", "explorer-results"]) {
      const element = this.querySelector(`[data-role="${role}"]`);
      if (element) element.style.display = "none";
    }
    for (const role of ["explorer-quick-result", "explorer-serial-result"]) {
      const element = this.querySelector(`[data-role="${role}"]`);
      if (element) element.textContent = "";
    }
    const deviceSelect = this.querySelector('[data-role="explorer-device"]');
    if (deviceSelect) deviceSelect.innerHTML = '<option value="">Select device...</option>';
  }

  // A step carries no lists, only what it added; every other event carries the
  // whole scan.
  applyExplorerEvent(event) {
    if (event.event === "step") {
      const { groups = [], results = [] } = this._explorerScan || {};
      if (event.group_result) groups.push(event.group_result);
      if (event.register_result) results.push(event.register_result);
      this._explorerScan = { ...event, groups, results };
    } else {
      this._explorerScan = event;
    }
    this.renderExplorerScan(this._explorerScan);
  }

  renderExplorerScan(state) {
    const progressDiv = this.querySelector('[data-role="explorer-progress"]');
    const progressFill = this.querySelector('[data-role="explorer-progress-fill"]');
    const progressText = this.querySelector('[data-role="explorer-progress-text"]');
    const statusEl = this.querySelector('[data-role="explorer-status"]');
    const scanButton = this.querySelector('[data-role="explorer-scan"]');
    const cancelButton = this.querySelector('[data-role="explorer-cancel"]');
    const groupsDiv = this.querySelector('[data-role="explorer-groups"]');
    const groupsBody = this.querySelector('[data-role="explorer-groups-body"]');
    const resultsDiv = this.querySelector('[data-role="explorer-results"]');
    const resultCount = this.querySelector('[data-role="explorer-result-count"]');
    const phase = state.phase || "idle";
    const progress = state.progress || {};
    const pct = progress.percent || 0;
    if (progressDiv) progressDiv.style.display = phase === "idle" ? "none" : "";
    if (progressFill) progressFill.style.width = `${pct}%`;
    if (progressText) progressText.textContent = `${pct}% — ${progress.description || phase}`;
    if (statusEl) statusEl.textContent = `${phase} (${state.completed_reads || 0}/${state.total_reads || 0})`;
    // Groups
    const groups = state.groups || [];
    if (groups.length > 0 && groupsDiv && groupsBody) {
      groupsDiv.style.display = "";
      groupsBody.innerHTML = groups.map((g) => {
        return `<tr><td>0x${escapeHtml(g.group_hex)}</td><td>${g.exists ? "yes" : "no"}</td><td>${g.instanced ? "yes" : "-"}</td><td>${formatFixed(g.value, 2)}</td></tr>`;
      }).join("");
    }
    // Results
    this._explorerResults = state.results || [];
    if (this._explorerResults.length > 0 && resultsDiv) {
      resultsDiv.style.display = "";
      if (resultCount) resultCount.textContent = `(${this._explorerResults.length} registers)`;
      this.renderExplorerResults();
    }
    // Terminal state
    if (phase === "done" || phase === "cancelled" || phase === "error") {
      this.stopExplorerFollow();
      if (scanButton) scanButton.disabled = false;
      if (cancelButton) cancelButton.disabled = true;
      if (phase === "error" && statusEl) statusEl.textContent = `Error: ${state.error || "unknown"}`;
    }
  }

  renderExplorerResults() {
    const resultsBody = this.querySelector('[data-role="explorer-results-body"]');
    if (!resultsBody || !this._explorerResults) return;
    const typeSelect = this.querySelector('[data-role="explorer-type-select"]');
    const type = typeSelect ? typeSelect.value : "exp";
    resultsBody.innerHTML = this._explorerResults.map((r) => {
      const decoded = r.error ? escapeHtml(r.error) : escapeHtml(explorerDecode(r.raw_hex, r.raw_len, type));
      const cls = r.error ? ' class="explorer-error"' : "";
      return `<tr${cls}><td>0x${escapeHtml(Number(r.group).toString(16).padStart(2, "0"))}</td><td>0x${escapeHtml(Number(r.instance).toString(16).padStart(2, "0"))}</td><td>${escapeHtml(r.addr_hex)}</td><td>${escapeHtml(r.raw_hex || "")}</td><td>${decoded}</td><td>${r.raw_len}</td></tr>`;
    }).join("");
  }

  recastExplorerResults() {
    this.renderExplorerResults();
  }

  async explorerQuickRead() {
    const deviceSelect = this.querySelector('[data-role="explorer-device"]');
    const opcodeSelect = this.querySelector('[data-role="explorer-opcode"]');
    const resultEl = this.querySelector('[data-role="explorer-quick-result"]');
    const kindSelect = this.querySelector('[data-role="explorer-kind"]');
    if (!deviceSelect || !deviceSelect.value) {
      if (resultEl) resultEl.textContent = "Select a device first";
      return;
    }
    const kind = kindSelect ? kindSelect.value : "b524";
    const target = deviceSelect.value;
    const b509OpcodeSelect = this.querySelector('[data-role="explorer-b509-opcode"]');
    const opcode = kind === "b509" ? b509OpcodeSelect?.value || "0d" : opcodeSelect?.value || "02";
    const group = this.querySelector('[data-role="explorer-quick-group"]')?.value || "00";
    const instance = this.querySelector('[data-role="explorer-quick-instance"]')?.value || "00";
    const addr = this.querySelector('[data-role="explorer-quick-addr"]')?.value || "0000";
    if (kind === "b524") {
      if (!isValidHex(group, 2)) { if (resultEl) resultEl.textContent = "Invalid hex in GG field"; return; }
      if (!isValidHex(instance, 2)) { if (resultEl) resultEl.textContent = "Invalid hex in II field"; return; }
    }
    if (!isValidHex(addr, 4)) { if (resultEl) resultEl.textContent = "Invalid hex in RR/Addr field"; return; }
    try {
      if (resultEl) resultEl.textContent = "Reading...";
      const args = { kind, target: Number(target), opcode: parseInt(opcode, 16), addr: parseInt(addr, 16) };
      if (kind === "b524") {
        args.group = parseInt(group, 16);
        args.instance = parseInt(instance, 16);
      }
      const reply = await this._callNativeMethod("explorer_read", args);
      if (reply.errors) {
        if (resultEl) resultEl.textContent = `Error: ${nativeFailure(reply)}`;
      } else {
        const { data } = reply;
        const typeSelect = this.querySelector('[data-role="explorer-type-select"]');
        const type = typeSelect ? typeSelect.value : "exp";
        const decoded = explorerDecode(data.raw_hex, data.raw_len, type);
        if (resultEl) resultEl.textContent = `${data.raw_hex} → ${decoded} (${data.raw_len}B)`;
      }
    } catch (err) {
      if (resultEl) resultEl.textContent = `Error: ${err.message}`;
    }
  }

  async explorerReadSerial() {
    const deviceSelect = this.querySelector('[data-role="explorer-device"]');
    const resultEl = this.querySelector('[data-role="explorer-serial-result"]');
    if (!deviceSelect || !deviceSelect.value) {
      if (resultEl) resultEl.textContent = "Select a device first";
      return;
    }
    try {
      if (resultEl) resultEl.textContent = "Reading...";
      const reply = await this._callNativeMethod("explorer_identification", { target: parseInt(deviceSelect.value, 10) });
      if (reply.errors) {
        if (resultEl) resultEl.textContent = `Error: ${nativeFailure(reply)}`;
      } else {
        if (resultEl) resultEl.textContent = reply.data.serial || "(empty)";
      }
    } catch (err) {
      if (resultEl) resultEl.textContent = `Error: ${err.message}`;
    }
  }

  bindPairingEvents() {
    const onClick = (role, action) => {
      const element = this.querySelector(`[data-role="${role}"]`);
      if (element) element.addEventListener("click", action);
    };
    onClick("pairing-refresh-status", () => void this.refreshPairingStatus().catch((error) => this.showPairingError(error)));
	 onClick("pairing-retry-pending", () => void this.refreshAndRetryPendingPairingMutation().catch((error) => this.showPairingError(error)));
    onClick("pairing-refresh-discovered", () => void this.refreshPairingPartners("discovered").catch((error) => this.showPairingError(error, "pair")));
    onClick("pairing-refresh-candidate", () => void this.refreshPairingPartners("candidate").catch((error) => this.showPairingError(error, "pair")));
    onClick("pairing-refresh-links", () => {
      const view = this.querySelector('[data-role="pairing-links-view"]')?.value || "trusted";
      void this.refreshPairingPartners(view).catch((error) => this.showPairingError(error, "links"));
    });
    onClick("pairing-refresh-topology-peers", () => void this.refreshPairingTopologyPeers().catch((error) => this.showPairingError(error, "topology")));
    onClick("pairing-window-open", () => void this.openPairingWindow().catch((error) => this.showPairingError(error)));
    onClick("pairing-window-close", () => void this.closePairingWindow().catch((error) => this.showPairingError(error)));
    onClick("pairing-candidate-cancel", () => void this.cancelPairingCandidate().catch((error) => this.showPairingError(error)));
    onClick("pairing-candidate-confirm", () => {
      const value = this.querySelector('[data-role="pairing-confirm-ski"]')?.value || "";
      void this.confirmPairingCandidate(value).catch((error) => this.showPairingError(error));
    });
    this.querySelectorAll("[data-pairing-workspace-target]").forEach((button) => {
      button.addEventListener("click", () => {
        const workspace = button.getAttribute("data-pairing-workspace-target") || "";
        this.switchPairingWorkspace(workspace);
        if (workspace === "links") void this.refreshPairingPartners("trusted").catch((error) => this.showPairingError(error, "links"));
        if (workspace === "topology") void this.refreshPairingTopologyPeers().catch((error) => this.showPairingError(error, "topology"));
      });
    });
	for (const partners of this.querySelectorAll('[data-role="pairing-selection-controls"], [data-role="pairing-pair-partners"], [data-role="pairing-links-partners"], [data-role="pairing-topology-peers"]')) {
      partners.addEventListener("click", (event) => {
        const button = event.target?.closest?.("[data-pairing-action]");
        if (!button) return;
        const action = button.getAttribute("data-pairing-action");
        const id = button.getAttribute("data-pairing-id") || "";
        const operations = {
          select: () => this.selectPairingObservation(id),
          connect: () => this.connectPairingSelection(),
          retry: () => this.retryPairingPartner(id),
		  "arm-untrust": () => this.armPairingUntrust(id),
		  untrust: () => this.untrustPairingPartner(id),
          topology: async () => {
            this.switchPairingWorkspace("topology");
            return this.loadPairingTopologyRoot(id);
          },
        };
        if (operations[action]) void operations[action]().catch((error) => this.showPairingError(error));
      });
    }
    const tree = this.querySelector('[data-role="pairing-topology-tree"]');
    if (tree) {
      tree.addEventListener("click", (event) => {
        const button = event.target?.closest?.("[data-pairing-topology-action]");
        if (!button) return;
        const nodeID = button.getAttribute("data-pairing-node") || "";
        const cursor = button.getAttribute("data-pairing-cursor") || "";
        void this.loadPairingTopologyChildren(nodeID, cursor).catch((error) => this.showPairingError(error));
      });
    }
    this._pairingVisibilityHandler = () => {
      if (document.visibilityState !== "visible") {
        this.clearPairingVisibilityAuthority();
        this.clearPairingTopologyTree();
      }
    };
    if (typeof document.addEventListener === "function") {
      document.addEventListener("visibilitychange", this._pairingVisibilityHandler);
    }
    this.switchPairingWorkspace("pair");
  }

  switchPairingWorkspace(workspace) {
    if (!new Set(["pair", "links", "topology"]).has(workspace)) return;
    const previous = this._pairingWorkspace || "pair";
    if (previous !== workspace) {
      if (previous === "pair") {
        this.abortPairingFlow();
      } else if (previous === "links") {
        this._pairingUntrustArmedID = undefined;
      } else if (previous === "topology") {
        this.clearPairingTopologyTree();
      }
      if (this._pairingPendingMutation?.workspace === previous) this.clearPairingPendingMutation();
    }
    this._pairingWorkspace = workspace;
    this.querySelectorAll("[data-pairing-workspace]").forEach((panel) => {
      panel.hidden = panel.dataset?.pairingWorkspace !== workspace;
    });
    this.querySelectorAll("[data-pairing-workspace-target]").forEach((button) => {
      button.setAttribute("aria-current", button.dataset?.pairingWorkspaceTarget === workspace ? "page" : "false");
    });
  }

  // Pairing runs through native methods that one driver declares on one node.
  // The page finds that node by the method that opens the pairing window, so it
  // knows neither the driver nor its instance.
  async _pairingMethodKey(operation) {
    const anchor = await this._nativeMethodKey("open_pairing_window");
    if (operation !== "topology") return { ...anchor, local: operation };
    // The driver names the read that browses the devices of a partner. It is the
    // one method of the node that is neither an operation of this page nor a
    // two-part read or command such as `sessions_list`.
    const own = this._nativeMethodList.filter((key) => key.namespace === anchor.namespace && key.instance === anchor.instance
      && key.node === anchor.node && !PAIRING_OPERATIONS.has(key.local) && !key.local.includes("_"));
    if (own.length !== 1) throw pairingFailure("the driver declares no topology read");
    return own[0];
  }

  // Runs one pairing operation and returns { state_revision, data }. A failure
  // that the driver or the endpoint reported is terminal; a request without an
  // answer is not, because its outcome is unknown.
  async pairingCall(operation, args = {}, options = {}) {
	const stale = () => Number.isSafeInteger(options.pairingGeneration) && !this.isCurrentPairingGeneration(options.pairingGeneration);
    let key;
    try {
      key = await this._pairingMethodKey(operation);
    } catch (error) {
      if (this._nativeMethodKeys && !this._nativeMethodKeys.has("open_pairing_window")) throw pairingFailure("no hosted driver serves pairing");
      throw error;
    }
	if (stale()) return { pairingStale: true };
    const reply = await this._invokeNativeMethod(key, args);
	if (stale()) return { pairingStale: true };
    const native = reply.data || {};
    const failure = reply.errors?.[0]?.message || reply.error || native.error?.code;
    if (failure) throw pairingFailure(failure);
    // A read answers with an envelope, a mutation with its result fields.
    const { state_revision, ...result } = native;
    const payload = { state_revision, data: Object.hasOwn(native, "contract") ? native.data : result };
    if (Number.isSafeInteger(payload.state_revision) && payload.state_revision > 0) {
      this._pairingStateRevision = payload.state_revision;
    }
    return payload;
  }

  // The state revision that a mutation is bound to. Without one the driver would
  // act on its current state instead of the state this page shows.
  pairingRevision() {
	if (!(this._pairingStateRevision > 0)) throw new Error("refresh the pairing state first");
	return this._pairingStateRevision;
  }

  async refreshPairingStatus() {
	const expectedActionID = this._pairingActiveActionID;
    const payload = await this.pairingCall("status");
	this.applyPairingStatus(payload, expectedActionID);
    return payload;
  }

  applyPairingStatus(payload, expectedActionID = this._pairingActiveActionID) {
    const status = this.querySelector('[data-role="pairing-status"]');
    if (status) status.textContent = JSON.stringify(payload?.data || {}, null, 2);
	this.renderPairingActiveAction(payload?.data?.active_action, expectedActionID);
  }

  async refreshPairingPartners(view) {
    const allowed = new Set(["trusted", "connected", "discovered", "candidate"]);
    if (!allowed.has(view)) throw new Error("invalid partner view");
	const candidateGeneration = view === "candidate" ? this.advancePairingCandidateGeneration() : undefined;
	if (!this._pairingPendingMutation) this._pairingUntrustArmedID = undefined;
	const payload = await this.pairingCall("partners", { view });
	const rows = Array.isArray(payload?.data?.partners) ? payload.data.partners : [];
	if (view === "candidate" && !this.isCurrentPairingCandidateGeneration(candidateGeneration)) return payload;
	this._pairingPartnerView = view;
	this._pairingPartnerRows = view === "candidate" ? undefined : rows.map((row) => ({ ...row }));
	if (view === "candidate") {
	  this.clearPairingCandidateState();
	}
	if (view === "candidate" && rows.length === 1) {
	  this._pairingCandidate = { ...rows[0] };
      const candidate = this.querySelector('[data-role="pairing-candidate"]');
	  if (candidate) candidate.textContent = JSON.stringify(this._pairingCandidate, null, 2);
	  const expiry = Date.parse(this._pairingCandidate.candidate_expires_at || "");
	  if (Number.isFinite(expiry)) {
		const delay = Math.max(0, Math.min(expiry - Date.now(), 24 * 60 * 60 * 1000));
		this._pairingCandidateTimer = setTimeout(() => this.clearPairingCandidate(), delay);
	  }
    }
	this.renderPairingPartners(rows, view);
	return payload;
  }

  async refreshPairingTopologyPeers() {
    this.clearPairingTopologyTree();
    const payload = await this.pairingCall("partners", { view: "connected" });
    const rows = Array.isArray(payload?.data?.partners) ? payload.data.partners : [];
    this.renderPairingTopologyPeers(rows);
    return payload;
  }

  pairingPartnerContainer(view) {
    const role = view === "trusted" || view === "connected" ? "pairing-links-partners" : "pairing-pair-partners";
    return this.querySelector(`[data-role="${role}"]`);
  }

  renderPairingPartners(rows, view) {
	this.renderPairingSelectionControls();
	const container = this.pairingPartnerContainer(view);
    if (!container) return;
    const rendered = rows.map((row) => {
      const safe = escapeHtml(JSON.stringify(row, null, 2));
      const id = escapeHtml(row.partner_id || row.observation_id || "");
      let actions = "";
      if (view === "discovered" && row.observation_id) actions += `<button class="button" data-pairing-action="select" data-pairing-id="${id}">Select without dial</button>`;
	  if (view === "trusted" && row.partner_id) {
		actions += `<button class="button" data-pairing-action="retry" data-pairing-id="${id}">Retry</button>`;
		actions += this._pairingUntrustArmedID === row.partner_id
		  ? `<button class="button" data-pairing-action="untrust" data-pairing-id="${id}">Confirm untrust</button>`
		  : `<button class="button" data-pairing-action="arm-untrust" data-pairing-id="${id}">Arm untrust</button>`;
	  }
      if (view === "connected" && row.partner_id) actions += `<button class="button" data-pairing-action="topology" data-pairing-id="${id}">Open topology</button>`;
      const state = view === "trusted" ? '<p class="pairing-partner-state">Disconnected — Reconnect required</p>' : "";
      return `<article class="pairing-partner">${state}<pre>${safe}</pre><div class="snapshot-controls">${actions}</div></article>`;
    }).join("");
	container.innerHTML = rendered || '<div class="muted-inline">No partners in this view.</div>';
  }

  renderPairingSelectionControls() {
	const container = this.querySelector?.('[data-role="pairing-selection-controls"]');
	if (!container) return;
	container.innerHTML = this._pairingSelection
	  ? '<button class="button" data-pairing-action="connect" type="button">Connect selected partner</button><input class="search timeline-filter" data-role="pairing-connect-pin" type="password" autocomplete="off" spellcheck="false" inputmode="text" minlength="8" maxlength="16" placeholder="Optional 8–16 ASCII hexadecimal PIN" aria-label="Optional pairing PIN" />'
	  : "";
  }

  renderPairingTopologyPeers(rows) {
    const container = this.querySelector('[data-role="pairing-topology-peers"]');
    if (!container) return;
    const rendered = rows.map((row) => {
      const safe = escapeHtml(JSON.stringify(row, null, 2));
      const id = escapeHtml(row.partner_id || "");
      return `<article class="pairing-partner"><p class="pairing-partner-state">Live session</p><pre>${safe}</pre><button class="button" data-pairing-action="topology" data-pairing-id="${id}">Load topology snapshot</button></article>`;
    }).join("");
    container.innerHTML = rendered || '<div class="muted-inline">No live session. Open Connections to reconnect.</div>';
  }

  async pairingMutation(operation, args, pairingGeneration) {
	const serializedArgs = JSON.stringify({ ...args, expected_state_revision: this.pairingRevision() });
	let pending = this._pairingPendingMutation;
	if (pending && (pending.operation !== operation || pending.args !== serializedArgs)) {
	  throw new Error("previous pairing action's outcome is unknown; retry the exact action");
	}
	if (!pending) {
	  pending = {
		operation,
		args: serializedArgs,
		workspace: this._pairingWorkspace || "pair",
		idempotencyKey: crypto.randomUUID(),
		expiresAt: Date.now() + 2 * 60 * 1000,
		pairingGeneration,
	  };
	  this._pairingPendingMutation = pending;
	  this._pairingPendingMutationTimer = setTimeout(() => {
		if (this._pairingPendingMutation === pending) this.clearPairingPendingMutation();
	  }, Math.max(0, pending.expiresAt - Date.now()));
	  this.updatePairingPendingRetryControl();
	}
	try {
	  const payload = await this.sendPairingMutation(pending, pairingGeneration);
	  if (payload?.pairingStale || (Number.isSafeInteger(pairingGeneration) && !this.isCurrentPairingGeneration(pairingGeneration)) || this._pairingPendingMutation !== pending) {
		return { pairingStale: true };
	  }
	  this.clearPairingPendingMutation();
	  this.retirePairingCandidateForMutation(pending.operation);
	  this.applyPairingStatus(payload);
	  return payload;
	} catch (error) {
	  if (Number.isSafeInteger(pairingGeneration) && !this.isCurrentPairingGeneration(pairingGeneration)) {
		return { pairingStale: true };
	  }
	  if (error?.pairingTerminal) this.clearPairingPendingMutation();
	  throw error;
	}
  }

  sendPairingMutation(pending, pairingGeneration) {
	return this.pairingCall(pending.operation, { ...JSON.parse(pending.args), idempotency_key: pending.idempotencyKey }, { pairingGeneration });
  }

  async retryPendingPairingMutation() {
	const pending = this._pairingPendingMutation;
	if (!pending) throw new Error("no pending pairing action to retry");
	if (!Number.isFinite(pending.expiresAt) || pending.expiresAt <= Date.now()) {
	  this.clearPairingPendingMutation();
	  throw new Error("pending pairing action replay expired");
	}
	try {
	  const payload = await this.sendPairingMutation(pending, pending.pairingGeneration);
	  if (payload?.pairingStale || (Number.isSafeInteger(pending.pairingGeneration) && !this.isCurrentPairingGeneration(pending.pairingGeneration)) || this._pairingPendingMutation !== pending) {
		return { pairingStale: true };
	  }
	  this.clearPairingPendingMutation();
	  this.retirePairingCandidateForMutation(pending.operation);
	  this.applyPairingStatus(payload);
	  return payload;
	} catch (error) {
	  if (Number.isSafeInteger(pending.pairingGeneration) && !this.isCurrentPairingGeneration(pending.pairingGeneration)) {
		return { pairingStale: true };
	  }
	  if (error?.pairingTerminal) this.clearPairingPendingMutation();
	  throw error;
	}
  }

  async refreshAndRetryPendingPairingMutation() {
	try {
	  await this.refreshPairingStatus();
	  return await this.retryPendingPairingMutation();
	} catch (error) {
	  if (error?.pairingTerminal) this.clearPairingPendingMutation();
	  throw error;
	}
  }

  async openPairingWindow() {
    return this.pairingMutation("open_pairing_window", { duration_ns: 300 * 1e9 });
  }

  async closePairingWindow() {
	try {
	  const result = await this.pairingMutation("close_pairing_window", {});
	  this._pairingSelection = undefined;
	  return result;
	} catch (error) {
	  if (error?.pairingTerminal) {
		this.clearPairingCandidate();
		this._pairingSelection = undefined;
	  }
	  throw error;
	}
  }

  async selectPairingObservation(observationID) {
    const input = this.querySelector('[data-role="pairing-select-ski"]');
    const expectedSKI = input?.value || "";
    if (input) input.value = "";
    if (!/^[0-9a-f]{40}$/.test(expectedSKI)) throw new Error("enter the complete OOB SKI before selection");
	const pairingGeneration = this.abortPairingFlow();
	const payload = await this.pairingMutation("select", { observation_id: observationID, ski: expectedSKI }, pairingGeneration);
	if (payload?.pairingStale || !this.isCurrentPairingGeneration(pairingGeneration)) return payload;
    const selectionID = payload?.data?.selection_id;
    if (!selectionID) throw new Error("selection authority missing");
	this._pairingSelection = { id: selectionID, pairingGeneration };
    this.renderPairingPartners([], "discovered");
    return payload;
  }

  async connectPairingSelection() {
	const input = this.querySelector?.('[data-role="pairing-connect-pin"]');
	const selection = this._pairingSelection;
	const selectionID = selection?.id;
	if (!selectionID) {
	  if (input) input.value = "";
	  this.renderPairingSelectionControls();
	  throw new Error("no active partner selection");
	}
	const pairingGeneration = Number.isSafeInteger(selection.pairingGeneration) ? selection.pairingGeneration : this.currentPairingGeneration();
	if (!this.isCurrentPairingGeneration(pairingGeneration)) {
	  if (input) input.value = "";
	  this._pairingSelection = undefined;
	  this.renderPairingSelectionControls();
	  throw new Error("partner selection flow expired");
	}
	const pin = input?.value || "";
	if (input) input.value = "";
	if (pin && !/^[0-9A-Fa-f]{8,16}$/.test(pin)) throw new Error("enter an exact 8–16 ASCII hexadecimal PIN");
	const args = { selection_id: selectionID, expected_state_revision: this.pairingRevision(), idempotency_key: crypto.randomUUID() };
	if (pin) args.pin = pin;
	this._pairingSelection = undefined;
	this.renderPairingSelectionControls();
	try {
	  const result = await this.pairingCall(pin ? "connect_with_pin" : "connect", args, { pairingGeneration });
	  if (result?.pairingStale || !this.isCurrentPairingGeneration(pairingGeneration)) return result;
	  const actionID = result?.data?.action_id;
	  if (!actionID) throw new Error("pairing action authority missing");
	  this._pairingPINRequested = false;
	  this.clearPairingActiveAction();
	  this._pairingActiveActionID = actionID;
	  this.pollPairingActiveAction(actionID);
	  return result;
	} catch (error) {
	  if (!this.isCurrentPairingGeneration(pairingGeneration)) return { pairingStale: true };
	  // A failed delivery cannot be replayed because the PIN is deliberately not retained.
	  this.abortPairingFlow();
	  throw error;
	}
  }

  pollPairingActiveAction(actionID) {
	if (!actionID || this._pairingActiveActionID !== actionID) return;
	if (this._pairingActiveActionTimer) clearTimeout(this._pairingActiveActionTimer);
	this._pairingActiveActionTimer = setTimeout(() => {
	  this.refreshPairingStatus().then(() => {
		const active = this._pairingLastActiveAction;
		if (active?.action_id === actionID && active.state !== "terminal") this.pollPairingActiveAction(actionID);
	  }).catch((error) => {
		this._pairingActiveActionRetries = (this._pairingActiveActionRetries || 0) + 1;
		if (this._pairingActiveActionRetries <= 1 && this._pairingActiveActionID === actionID) this.pollPairingActiveAction(actionID);
		else { this.clearPairingActiveAction(); this.showPairingError(error, "pair"); }
	  });
	}, 1000);
  }

  renderPairingActiveAction(action, expectedActionID = this._pairingActiveActionID) {
	if (!expectedActionID || this._pairingActiveActionID !== expectedActionID) return;
	if (!action || typeof action !== "object" || action.action_id !== expectedActionID) {
	  this.abortPairingFlow();
	  return;
	}
	this._pairingLastActiveAction = { ...action };
	const expiry = Date.parse(action.expiry || "");
	if (!Number.isFinite(expiry) || expiry <= Date.now()) { this.abortPairingFlow(); return; }
	const messages = {
	  pin_required: "This partner requires a PIN. Select it again, then enter the exact PIN.",
	  pin_optional: "The partner reports an optional PIN. Select it again to supply one if required.",
	  pin_busy: "The partner is busy processing PIN pairing. Try again after selecting it again.",
	  pin_rejected: "The PIN was rejected. Re-enter it after selecting the partner again.",
	  pin_unavailable: "The PIN exchange is unavailable. Re-enter the PIN after selecting the partner again.",
	  pin_protocol_error: "The PIN exchange ended with a protocol error. Re-enter it after selecting the partner again.",
	};
	const outcome = action.outcome || "";
	const status = this.querySelector?.('[data-role="pairing-pair-status"]');
	if (status) status.textContent = messages[outcome] || (action.state === "terminal" ? `Pairing: ${outcome || "unknown_state"}` : "Pairing action is in progress.");
	if (action.state === "terminal") {
	  this.abortPairingFlow();
	}
  }

  clearPairingActiveAction() {
	if (this._pairingActiveActionTimer) clearTimeout(this._pairingActiveActionTimer);
	this._pairingActiveActionTimer = undefined;
	this._pairingActiveActionID = undefined;
	this._pairingLastActiveAction = undefined;
	this._pairingActiveActionRetries = 0;
  }

  async confirmPairingCandidate(expectedSKI) {
    if (!this._pairingCandidate || expectedSKI !== this._pairingCandidate.remote_ski) throw new Error("candidate SKI comparison does not match");
    try {
	  const result = await this.pairingMutation("confirm", { ski: expectedSKI });
	  return result;
	} catch (error) {
	  if (error?.pairingTerminal) this.clearPairingCandidate();
	  throw error;
    }
  }

  async cancelPairingCandidate() {
    const candidateSKI = this._pairingCandidate?.remote_ski;
    if (!candidateSKI) throw new Error("no candidate is loaded; refresh the candidate");
    try {
	  const result = await this.pairingMutation("cancel", { ski: candidateSKI });
	  return result;
	} catch (error) {
	  if (error?.pairingTerminal) this.clearPairingCandidate();
	  throw error;
    }
  }

  async retryPairingPartner(partnerID) {
	return this.pairingMutation("retry_trusted", { partner_id: partnerID });
  }

  armPairingUntrust(partnerID) {
	this._pairingUntrustArmedID = partnerID;
	this.renderPairingPartners(this._pairingPartnerRows || [], this._pairingPartnerView || "trusted");
  }

  async untrustPairingPartner(partnerID) {
	if (!partnerID || this._pairingUntrustArmedID !== partnerID) throw new Error("untrust is not armed for this partner");
	try {
	  const result = await this.pairingMutation("untrust", { partner_id: partnerID });
	  this._pairingUntrustArmedID = undefined;
	  return result;
	} catch (error) {
	  if (error?.pairingTerminal) this._pairingUntrustArmedID = undefined;
	  throw error;
	}
  }

	currentPairingCandidateGeneration() {
	  return Number.isSafeInteger(this._pairingCandidateGeneration) ? this._pairingCandidateGeneration : 0;
	}

	advancePairingCandidateGeneration() {
	  this._pairingCandidateGeneration = this.currentPairingCandidateGeneration() + 1;
	  return this._pairingCandidateGeneration;
	}

	isCurrentPairingCandidateGeneration(generation) {
	  return Number.isSafeInteger(generation) && generation === this.currentPairingCandidateGeneration();
	}

	retirePairingCandidateForMutation(operation) {
	  if (operation === "close_pairing_window" || operation === "confirm" || operation === "cancel") {
		this.clearPairingCandidate();
	  }
	}

	clearPairingCandidateState() {
	  if (this._pairingCandidateTimer) {
	  clearTimeout(this._pairingCandidateTimer);
	  this._pairingCandidateTimer = undefined;
	}
	this._pairingCandidate = undefined;
    const candidate = this.querySelector?.('[data-role="pairing-candidate"]');
    if (candidate) candidate.textContent = "";
	const input = this.querySelector?.('[data-role="pairing-confirm-ski"]');
	if (input) input.value = "";
	if (this._pairingPartnerView === "candidate") {
	  const partners = this.pairingPartnerContainer?.("candidate");
	  if (partners) partners.innerHTML = '<div class="muted-inline">Candidate view cleared.</div>';
	}
  }

	clearPairingCandidate() {
	  this.advancePairingCandidateGeneration();
	  this.clearPairingCandidateState();
	}

  clearPairingVisibilityAuthority() {
	this.abortPairingFlow();
	this._pairingUntrustArmedID = undefined;
  }

  currentPairingGeneration() {
	return Number.isSafeInteger(this._pairingGeneration) ? this._pairingGeneration : 0;
  }

  isCurrentPairingGeneration(generation) {
	return Number.isSafeInteger(generation) && generation === this.currentPairingGeneration();
  }

  advancePairingGeneration() {
	this._pairingGeneration = this.currentPairingGeneration() + 1;
	return this._pairingGeneration;
  }

  abortPairingFlow() {
	const pairingGeneration = this.advancePairingGeneration();
	this.clearPairingCandidate();
	this._pairingSelection = undefined;
	this._pairingPINRequested = false;
	this.clearPairingPendingMutation();
	this.clearPairingActiveAction();
	for (const role of ["pairing-connect-pin", "pairing-select-ski", "pairing-confirm-ski"]) {
	  const input = this.querySelector?.(`[data-role="${role}"]`);
	  if (input) input.value = "";
	}
	this.renderPairingSelectionControls();
	return pairingGeneration;
  }

  clearPairingPendingMutation() {
	if (this._pairingPendingMutationTimer) {
	  clearTimeout(this._pairingPendingMutationTimer);
	  this._pairingPendingMutationTimer = undefined;
	}
	this._pairingPendingMutation = undefined;
	this.updatePairingPendingRetryControl();
  }

  updatePairingPendingRetryControl() {
	const retry = this.querySelector?.('[data-role="pairing-retry-pending"]');
	if (retry) retry.disabled = !this._pairingPendingMutation;
  }

  showPairingError(error, workspace = this._pairingWorkspace || "pair") {
    const code = error?.message || "unknown error";
    const messages = {
      disconnected: "No live session. Open Connections and use Retry to reconnect.",
      snapshot_expired: "The topology snapshot expired. Load a new snapshot.",
    };
    const missingTopology = code.endsWith("_topology_unavailable") ? "The live session has no topology yet. Reload the connected sessions." : "";
    const role = code === "admin_boundary_unavailable" ? "pairing-status" : `pairing-${workspace}-status`;
    const status = this.querySelector(`[data-role="${role}"]`) || this.querySelector('[data-role="pairing-status"]');
    if (status) status.textContent = messages[code] || missingTopology || `Pairing: ${code}`;
  }

  async loadPairingTopologyRoot(partnerID) {
    this.clearPairingTopologyTree();
    const payload = await this.pairingCall("topology", { partner_id: partnerID, request: "root" });
    this._pairingTopologyPartnerID = partnerID;
    this._pairingTopologySnapshotID = payload?.data?.snapshot_id;
    if (!this._pairingTopologySnapshotID) throw new Error("topology snapshot authority missing");
    this.renderPairingTopologyPage(payload.data, false);
    return payload;
  }

  async loadPairingTopologyChildren(nodeID, cursor = "") {
    if (!this._pairingTopologyPartnerID || !this._pairingTopologySnapshotID || (!nodeID && !cursor)) throw new Error("topology snapshot expired");
    const request = cursor ? "continue" : "children";
    const query = { partner_id: this._pairingTopologyPartnerID, request, snapshot_id: this._pairingTopologySnapshotID };
    if (nodeID) query.parent_node_id = nodeID;
    if (cursor) query.cursor = cursor;
    const payload = await this.pairingCall("topology", query);
    this.removePairingTopologyContinuation(nodeID, cursor);
    this.renderPairingTopologyPage(payload.data, true);
    return payload;
  }

  removePairingTopologyContinuation(nodeID, cursor) {
    if (!cursor) return;
    const tree = this.querySelector('[data-role="pairing-topology-tree"]');
    if (!tree) return;
    for (const control of tree.querySelectorAll?.('[data-pairing-topology-action="continue"]') || []) {
      if ((control.getAttribute("data-pairing-node") || "") !== nodeID) continue;
      if ((control.getAttribute("data-pairing-cursor") || "") !== cursor) continue;
      control.remove();
      return;
    }
  }

  renderPairingTopologyPage(page, append) {
    const tree = this.querySelector('[data-role="pairing-topology-tree"]');
    if (!tree) return;
    const nodes = Array.isArray(page?.nodes) ? page.nodes : [];
    const html = nodes.map((node) => {
      const nodeID = escapeHtml(node.node_id || "");
      const kind = escapeHtml(node.kind || "opaque");
      const payload = escapeHtml(JSON.stringify(node.payload ?? null, null, 2));
      return `<article class="pairing-topology-node" data-kind="${kind}"><strong>${kind}</strong><pre>${payload}</pre><button class="button" data-pairing-topology-action="children" data-pairing-node="${nodeID}">Expand</button></article>`;
    }).join("");
    const next = page?.next_cursor
      ? `<button class="button" data-pairing-topology-action="continue" data-pairing-node="${escapeHtml(page.parent_node_id || "")}" data-pairing-cursor="${escapeHtml(page.next_cursor)}">More</button>`
      : "";
    if (append) tree.innerHTML += html + next;
    else tree.innerHTML = html + next;
  }

  clearPairingTopologyTree() {
    this._pairingTopologyPartnerID = undefined;
    this._pairingTopologySnapshotID = undefined;
    const tree = this.querySelector?.('[data-role="pairing-topology-tree"]');
    if (tree) tree.innerHTML = "";
  }

  render() {
    const semanticCards = this._semanticHasValid
      ? this.querySelector('[data-role="semantic-list"]')?.innerHTML : undefined;
    // render() replaces the Portal DOM. A prior catalog is no longer visible,
    // so a failed bootstrap after reattach must not claim it is still shown.
    this._portalCatalogHasValid = false;
    this._admittedPortalCatalog = undefined;
    this._semanticGraphRequest?.controller.abort();
    this._semanticGraphViewRequest?.controller.abort();
    this._portalCatalogResourceIndex = undefined;
    this._portalCatalogEvidencePage = 0;
    this.innerHTML = `
      <div class="shell">
        <header class="topbar">
          <div class="brand">Helianthus Dynamic Portal</div>
          <div class="status" data-role="status">Gateway checking...</div>
          <select class="select" aria-label="Controller selector" disabled>
            <option>Controller</option>
          </select>
          <input class="search" type="search" data-role="search-input" aria-label="Search" placeholder="Search across layers" />
          <button class="button" data-role="theme-toggle" aria-label="Toggle theme">Theme</button>
        </header>
        <div class="content">
          <aside class="sidebar" aria-label="Portal sections">
            <h2>Views</h2>
            <button data-role="nav-registry" data-nav-target="section-registry" disabled><span class="nav-bullet"></span> Native Registry</button>
            <button data-role="nav-semantic" data-nav-target="section-semantic" disabled><span class="nav-bullet"></span> Semantic</button>
            <button data-role="nav-bus" data-nav-target="section-bus" disabled><span class="nav-bullet"></span> Bus</button>
            <button data-role="nav-projection" data-nav-target="section-projection" disabled><span class="nav-bullet"></span> Projection</button>
            <button data-role="nav-explorer" data-nav-target="section-explorer" disabled hidden><span class="nav-bullet"></span> Explorer</button>
            <button data-role="nav-adapter" data-nav-target="section-adapter" disabled><span class="nav-bullet"></span> Adapter</button>
            <button data-role="nav-timeline" data-nav-target="section-timeline" disabled><span class="nav-bullet"></span> Timeline</button>
            <button data-role="nav-snapshots" data-nav-target="section-snapshots" disabled><span class="nav-bullet"></span> Snapshots</button>
            <button data-role="nav-issue-builder" data-nav-target="section-issue-builder" disabled><span class="nav-bullet"></span> Issue Builder</button>
            <button data-role="nav-portal-catalog" data-nav-target="section-portal-catalog" disabled><span class="nav-bullet"></span> Catalog</button>
            <button data-role="nav-l7-catalog" data-nav-target="section-l7-catalog" disabled hidden><span class="nav-bullet"></span> L7 Catalog</button>
            <button data-role="nav-vaillant-b503" data-nav-target="section-vaillant-b503" disabled><span class="nav-bullet"></span> Vaillant B503</button>
			<button data-role="nav-pairing" data-nav-target="section-pairing" disabled><span class="nav-bullet"></span> Pairing</button>
            <button data-role="nav-configuration" data-nav-target="section-configuration"><span class="nav-bullet"></span> Configuration</button>
          </aside>
          <main class="main">
            <h1>Portal Overview</h1>
            <p class="hero">Explore registry, semantic state, projection topology and evidence workflows from one gateway-native surface.</p>
            <section id="section-configuration" class="registry-preview">
              <h2>Configuration</h2>
              <p>Passive observation and cache are always-on facilities. Availability still requires native evidence and admission.</p>
              <p data-role="config-notice" role="alert" aria-live="assertive" aria-atomic="true">Load configuration to view saved choices.</p>
              <form data-role="config-form">
                <fieldset data-role="config-fields" aria-label="Desired configuration choices"></fieldset>
                <button class="button" type="submit" data-role="config-save" disabled>Save desired choices</button>
                <button class="button" type="button" data-role="config-reload">Reload saved choices (discard edits)</button>
              </form>
            </section>
            <section id="section-registry" class="registry-preview">
              <h2>Native Registry Preview</h2>
              <ul data-role="registry-list">
                <li>Loading discovered devices...</li>
              </ul>
            </section>
            <section id="section-semantic" class="registry-preview">
              <h2>Semantic Preview</h2>
              <button type="button" data-role="semantic-graph-refresh">Load graph navigation</button>
              <nav aria-label="Semantic graph" data-role="semantic-graph-nav"></nav>
              <p role="status" data-role="semantic-graph-notice"></p>
              <div data-role="semantic-graph-view" aria-busy="false"></div>
              <button type="button" data-role="semantic-refresh">Refresh Contributions</button>
              <button type="button" data-role="semantic-previous" hidden>Previous Contributions</button>
              <button type="button" data-role="semantic-next" hidden>Next Contributions</button>
              <p data-role="semantic-notice" role="status" aria-live="polite" aria-atomic="true">Loading semantic contributions.</p>
              <ul data-role="semantic-list" role="status" aria-live="polite" aria-atomic="true" aria-busy="false">
                <li>Loading semantic snapshot...</li>
              </ul>
              <div data-role="pv-panel" hidden>
                <h3>PV Current</h3>
                <pre class="pv-output" data-role="pv-current">PV unavailable</pre>
              </div>
            </section>
            <section id="section-bus" class="registry-preview">
              <h2>Bus Observability</h2>
              <div class="bus-banner bus-state-unavailable" data-role="bus-banner">Loading bus observability...</div>
              <ul data-role="bus-observability">
                <li>Loading bus observability...</li>
              </ul>
            </section>
            <section id="section-projection" class="registry-preview">
              <h2>Projection Preview</h2>
              <div class="projection-controls disabled" data-role="projection-controls">
                <select class="select" data-role="projection-device-select" aria-label="Projection device" disabled>
                  <option value="">No projection devices</option>
                </select>
              </div>
              <ul data-role="projection-list">
                <li>Loading projection summary...</li>
              </ul>
              <div class="projection-uml-grid" data-role="projection-uml-grid">
                <p class="projection-empty">Select a device to view projection planes.</p>
              </div>
            </section>
            <section id="section-explorer" class="registry-preview">
              <h2>Register Explorer</h2>
              <div class="explorer-controls">
                <div class="explorer-row">
                  <select class="select" data-role="explorer-device" aria-label="Explorer device">
                    <option value="">Select device...</option>
                  </select>
                  <select class="select" data-role="explorer-kind" aria-label="Scan kind">
                    <option value="b524">B5.24 Extended Registers</option>
                    <option value="b509">B5.09 Registers</option>
                  </select>
                  <select class="select" data-role="explorer-opcode" aria-label="Opcode">
                    <option value="02">0x02 Local</option>
                    <option value="06">0x06 Remote</option>
                  </select>
                </div>
                <div class="explorer-row" data-role="explorer-b524-opts">
                  <label class="explorer-label">GG <input class="search explorer-input" data-role="explorer-group-min" type="text" value="00" size="3" /></label>
                  <label class="explorer-label">– <input class="search explorer-input" data-role="explorer-group-max" type="text" value="10" size="3" /></label>
                  <label class="explorer-label">II max <input class="search explorer-input" data-role="explorer-instance-max" type="text" value="0a" size="3" /></label>
                  <label class="explorer-label">RR max <input class="search explorer-input" data-role="explorer-register-max" type="text" value="0020" size="5" /></label>
                </div>
                <div class="explorer-row" data-role="explorer-b509-opts" style="display:none">
                  <select class="select" data-role="explorer-b509-opcode" aria-label="B509 opcode">
                    <option value="0d">0x0D Read</option>
                    <option value="29">0x29 Passive</option>
                  </select>
                  <label class="explorer-label">Addr min <input class="search explorer-input" data-role="explorer-b509-min" type="text" value="0000" size="5" /></label>
                  <label class="explorer-label">– max <input class="search explorer-input" data-role="explorer-b509-max" type="text" value="00ff" size="5" /></label>
                  <button class="button" data-role="explorer-b509-scanid" type="button">Read Serial</button>
                  <span class="muted-inline" data-role="explorer-serial-result"></span>
                </div>
                <div class="explorer-row">
                  <button class="button" data-role="explorer-scan" type="button">Start Scan</button>
                  <button class="button" data-role="explorer-cancel" type="button" disabled>Cancel</button>
                  <span class="muted-inline" data-role="explorer-status">Ready</span>
                </div>
              </div>
              <div class="explorer-progress" data-role="explorer-progress" style="display:none">
                <div class="explorer-progress-bar"><div class="explorer-progress-fill" data-role="explorer-progress-fill"></div></div>
                <span class="muted-inline" data-role="explorer-progress-text">0%</span>
              </div>
              <div data-role="explorer-groups" style="display:none">
                <h3>Discovered Groups</h3>
                <table class="explorer-table">
                  <thead><tr><th>Group</th><th>Exists</th><th>Instanced</th><th>Value</th></tr></thead>
                  <tbody data-role="explorer-groups-body"></tbody>
                </table>
              </div>
              <div data-role="explorer-results" style="display:none">
                <h3>Register Results <span class="muted-inline" data-role="explorer-result-count"></span></h3>
                <div class="explorer-row">
                  <label class="explorer-label">Type <select class="select" data-role="explorer-type-select">
                    <option value="hex">HEX</option>
                    <option value="exp" selected>EXP (float32)</option>
                    <option value="ulg">ULG (uint32)</option>
                    <option value="uin">UIN (uint16)</option>
                    <option value="sin">SIN (int16)</option>
                    <option value="uch">UCH (uint8)</option>
                    <option value="sch">SCH (int8)</option>
                    <option value="str">STR (string)</option>
                  </select></label>
                </div>
                <table class="explorer-table">
                  <thead><tr><th>Group</th><th>Inst</th><th>Addr</th><th>Raw</th><th>Decoded</th><th>Len</th></tr></thead>
                  <tbody data-role="explorer-results-body"></tbody>
                </table>
              </div>
              <div data-role="explorer-quick" style="display:none">
                <h3>Quick Read</h3>
                <div class="explorer-row">
                  <label class="explorer-label">GG <input class="search explorer-input" data-role="explorer-quick-group" type="text" value="00" size="3" /></label>
                  <label class="explorer-label">II <input class="search explorer-input" data-role="explorer-quick-instance" type="text" value="00" size="3" /></label>
                  <label class="explorer-label">RR <input class="search explorer-input" data-role="explorer-quick-addr" type="text" value="0000" size="5" /></label>
                  <button class="button" data-role="explorer-quick-read" type="button">Read</button>
                  <span class="muted-inline" data-role="explorer-quick-result"></span>
                </div>
              </div>
            </section>
            <section id="section-adapter" class="registry-preview">
              <h2>Adapter Hardware Info</h2>
              <div data-role="adapter-identity" class="adapter-panel">
                <h3>Identity</h3>
                <table class="explorer-table">
                  <tbody data-role="adapter-identity-body">
                    <tr><td colspan="2">Loading adapter info...</td></tr>
                  </tbody>
                </table>
              </div>
              <div data-role="adapter-telemetry" class="adapter-panel">
                <h3>Telemetry</h3>
                <table class="explorer-table">
                  <tbody data-role="adapter-telemetry-body">
                    <tr><td colspan="2">Waiting for telemetry data...</td></tr>
                  </tbody>
                </table>
              </div>
              <div class="muted-inline" data-role="adapter-refresh-status">Last refresh: never</div>
            </section>
            <section id="section-search" class="registry-preview">
              <h2>Search Results</h2>
              <ul data-role="search-list">
                <li>Loading search capability...</li>
              </ul>
            </section>
            <section id="section-timeline" class="registry-preview">
              <h2>Timeline</h2>
              <input class="search timeline-filter" data-role="timeline-correlation" type="search" placeholder="Filter by correlation id" aria-label="Filter timeline by correlation id" />
              <ul data-role="timeline-list">
                <li>Loading timeline capability...</li>
              </ul>
            </section>
            <section id="section-provenance" class="registry-preview">
              <h2>Provenance Inspector</h2>
              <input class="search timeline-filter" data-role="provenance-correlation" type="search" placeholder="Filter provenance by correlation id" aria-label="Filter provenance by correlation id" />
              <ul data-role="provenance-list">
                <li>Loading provenance capability...</li>
              </ul>
            </section>
            <section id="section-snapshots" class="registry-preview">
              <h2>Snapshots</h2>
              <div class="snapshot-controls">
                <input class="search timeline-filter" data-role="snapshot-label" type="search" placeholder="Snapshot label (optional)" aria-label="Snapshot label" />
                <button class="button" data-role="snapshot-capture" type="button">Capture</button>
                <input class="search timeline-filter snapshot-retention" data-role="snapshot-retention" type="number" min="1" max="500" placeholder="Retention max" aria-label="Snapshot retention max" />
                <button class="button" data-role="snapshot-retention-apply" type="button">Apply Retention</button>
              </div>
              <ul data-role="snapshots-list">
                <li>Loading snapshots capability...</li>
              </ul>
            </section>
            <section id="section-snapshot-diff" class="registry-preview">
              <h2>Snapshot Diff</h2>
              <div class="snapshot-controls">
                <input class="search timeline-filter" data-role="snapshot-diff-from" type="search" placeholder="from_id (optional)" aria-label="Snapshot diff from id" />
                <input class="search timeline-filter" data-role="snapshot-diff-to" type="search" placeholder="to_id (optional)" aria-label="Snapshot diff to id" />
                <button class="button" data-role="snapshot-diff-run" type="button">Run Diff</button>
              </div>
              <ul data-role="snapshot-diff-list">
                <li>Loading snapshot diff capability...</li>
              </ul>
            </section>
            <section id="section-sessions" class="registry-preview">
              <h2>Sessions</h2>
              <div class="snapshot-controls">
                <input class="search timeline-filter" data-role="session-name" type="search" placeholder="Session name" aria-label="Session name" />
                <button class="button" data-role="session-save" type="button">Save Session</button>
                <input class="search timeline-filter" data-role="session-load-id" type="search" placeholder="Session id" aria-label="Session id" />
                <button class="button" data-role="session-load" type="button">Load Session</button>
              </div>
              <ul data-role="sessions-list">
                <li>Loading sessions capability...</li>
              </ul>
            </section>
            <section id="section-issue-builder" class="registry-preview">
              <h2>Issue Builder</h2>
              <div class="snapshot-controls">
                <input class="search timeline-filter" data-role="issue-title" type="search" placeholder="Issue title" aria-label="Issue title" />
                <input class="search timeline-filter" data-role="issue-observation" type="search" placeholder="Observation" aria-label="Issue observation" />
                <input class="search timeline-filter" data-role="issue-hypothesis" type="search" placeholder="Hypothesis" aria-label="Issue hypothesis" />
                <button class="button" data-role="issue-draft-run" type="button">Draft Markdown</button>
                <button class="button" data-role="issue-export-run" type="button">Export Bundle</button>
              </div>
              <pre class="issue-preview" data-role="issue-preview">Loading issue builder capability...</pre>
            </section>
            <section id="section-portal-catalog" class="registry-preview">
              <div class="portal-catalog-heading">
                <h2>Contribution Catalog</h2>
                <button class="button" data-role="portal-catalog-refresh" type="button" disabled>Refresh Catalog</button>
              </div>
              <p class="muted-inline">Read-only admitted contributions, provenance, lifecycle, freshness, quality and projection summaries.</p>
              <p class="portal-catalog-notice" data-role="portal-catalog-notice" role="status" aria-live="polite" aria-atomic="true" hidden></p>
              <div data-role="portal-catalog-body" role="status" aria-live="polite" aria-atomic="true">
                <p class="portal-catalog-unavailable">Catalog unavailable. No admitted catalog is currently available.</p>
              </div>
            </section>
            <section id="section-l7-catalog" class="registry-preview">
              <h2>L7 Standard Catalog</h2>
              <p class="muted-inline">Read-only view over the ebus_standard L7 catalog (M5_PORTAL). Services, commands with 14-tuple identity, and a decode sandbox.</p>
              <div class="snapshot-controls">
                <button class="button" data-role="l7-refresh-services" type="button">Refresh Services</button>
                <input class="search timeline-filter" data-role="l7-pb-filter" type="search" placeholder="Filter commands by PB (e.g. 5 or 0x05)" aria-label="Filter commands by PB" />
                <button class="button" data-role="l7-refresh-commands" type="button">Refresh Commands</button>
                <span class="error" data-role="l7-commands-pb-error" style="display:none"></span>
                <input class="search timeline-filter" data-role="l7-command-id" type="search" placeholder="Command id (e.g. ebus_standard.service_data.start_counts)" aria-label="Command id" />
                <button class="button" data-role="l7-refresh-command" type="button">Load Command</button>
              </div>
              <h3>Services</h3>
              <div data-role="l7-services-body">
                <div class="muted-inline">Click Refresh Services to load the catalog.</div>
              </div>
              <h3>Commands</h3>
              <div data-role="l7-commands-body">
                <div class="muted-inline">Click Refresh Commands to list commands.</div>
              </div>
              <h3>Command Detail</h3>
              <div data-role="l7-command-body">
                <div class="muted-inline">Enter a command id and click Load Command.</div>
              </div>
              <h3>Decode Sandbox</h3>
              <div class="snapshot-controls">
                <input class="search timeline-filter" data-role="l7-decode-pb" type="text" placeholder="pb (0..255 or 0xNN)" aria-label="Decode PB" size="5" />
                <input class="search timeline-filter" data-role="l7-decode-sb" type="text" placeholder="sb (0..255 or 0xNN)" aria-label="Decode SB" size="5" />
                <select class="select" data-role="l7-decode-direction" aria-label="Decode direction">
                  <option value="request">request</option>
                  <option value="response">response</option>
                </select>
                <select class="select" data-role="l7-decode-frame-type" aria-label="Decode frame type">
                  <option value="addressed">addressed</option>
                  <option value="broadcast">broadcast</option>
                  <option value="initiator_initiator">initiator_initiator</option>
                  <option value="controller_broadcast">controller_broadcast</option>
                </select>
                <input class="search timeline-filter" data-role="l7-decode-payload" type="text" placeholder="payload_hex" aria-label="Decode payload hex" />
                <button class="button" data-role="l7-decode-submit" type="button">Decode</button>
              </div>
              <div class="muted-inline" data-role="l7-decode-status">Idle.</div>
              <div class="error" data-role="l7-decode-error" style="display:none"></div>
              <pre class="issue-preview" data-role="l7-decode-output"></pre>
            </section>
            <section id="section-vaillant-b503" class="registry-preview">
              <h2>Vaillant B503</h2>
              <p class="muted-inline">Read-only diagnostics over the Vaillant B503 namespace (errors, service, live-monitor). Install-writes are intentionally omitted per plan AD02.</p>
              <div data-role="vaillant-b503-body">
                <div class="muted-inline">Loading Vaillant B503 capability...</div>
              </div>
            </section>
			<section id="section-pairing" class="registry-preview pairing-workbench">
			  <div class="pairing-heading-row">
			    <div>
			      <h2>Pairing</h2>
			      <p class="muted-inline">Host operator workbench. Pairing authority and raw protocol data stay only in this active view.</p>
			    </div>
			    <button class="button" data-role="pairing-refresh-status" type="button">Refresh health</button>
			  </div>
			  <div class="bus-banner bus-state-unavailable pairing-health-strip" data-role="pairing-status" role="status" aria-live="polite" aria-atomic="true">Loading pairing health.</div>
			  <nav class="pairing-workspace-nav" data-role="pairing-workspace-nav" aria-label="Pairing workspaces">
			    <button class="button" data-pairing-workspace-target="pair" type="button" aria-current="page"><strong>Pairing</strong><span>Discover and establish trust</span></button>
			    <button class="button" data-pairing-workspace-target="links" type="button" aria-current="false"><strong>Connections</strong><span>Trust and live sessions</span></button>
			    <button class="button" data-pairing-workspace-target="topology" type="button" aria-current="false"><strong>Topology</strong><span>Read-only topology</span></button>
			  </nav>

			  <section class="pairing-workspace" data-pairing-workspace="pair" aria-labelledby="pairing-pair-heading">
			    <div class="pairing-workspace-heading">
			      <div><h3 id="pairing-pair-heading">Pair a device</h3><p class="muted-inline">Open discovery, verify the independent OOB SKI, connect, then confirm the TLS-bound candidate.</p></div>
			      <div class="snapshot-controls">
			        <button class="button" data-role="pairing-window-open" type="button">Open pairing window</button>
			        <button class="button" data-role="pairing-window-close" type="button">Close pairing window</button>
			      </div>
			    </div>
			    <div class="pairing-workspace-status muted-inline" data-role="pairing-pair-status" role="status" aria-live="polite" aria-atomic="true">Pairing controls are ready.</div>
			    <div class="snapshot-controls">
			      <button class="button" data-role="pairing-refresh-discovered" type="button">Refresh discovered services</button>
			      <button class="button" data-role="pairing-refresh-candidate" type="button">Refresh candidate</button>
			      <button class="button" data-role="pairing-retry-pending" type="button" disabled>Retry pending action</button>
			    </div>
			    <label class="pairing-field" for="pairing-select-ski">Independent OOB SKI <span>40 lowercase hexadecimal characters</span></label>
				    <input id="pairing-select-ski" class="search timeline-filter pairing-ski-input" data-role="pairing-select-ski" autocomplete="off" inputmode="text" spellcheck="false" maxlength="40" placeholder="Enter the SKI before Select" />
				    <div class="snapshot-controls" data-role="pairing-selection-controls"></div>
				    <div data-role="pairing-pair-partners"><div class="muted-inline">No discovered service loaded.</div></div>
			    <div class="pairing-candidate-panel">
			      <h4>TLS-bound candidate</h4>
			      <pre data-role="pairing-candidate"></pre>
			      <label class="pairing-field" for="pairing-confirm-ski">Confirm complete candidate SKI <span>Must exactly match the independent value</span></label>
			      <input id="pairing-confirm-ski" class="search timeline-filter pairing-ski-input" data-role="pairing-confirm-ski" autocomplete="off" inputmode="text" spellcheck="false" maxlength="40" placeholder="Retype the complete SKI" />
			      <div class="snapshot-controls">
			        <button class="button" data-role="pairing-candidate-confirm" type="button">Confirm exact SKI</button>
			        <button class="button" data-role="pairing-candidate-cancel" type="button">Cancel candidate</button>
			      </div>
			    </div>
			  </section>

			  <section class="pairing-workspace" data-pairing-workspace="links" aria-labelledby="pairing-links-heading" hidden>
			    <div class="pairing-workspace-heading">
			      <div><h3 id="pairing-links-heading">Associations and sessions</h3><p class="muted-inline">Trusted associations persist independently from live sessions. Retry is always an explicit operator action.</p></div>
			      <div class="snapshot-controls">
			        <select class="select" data-role="pairing-links-view" aria-label="Partner view">
			          <option value="trusted">Trusted associations</option>
			          <option value="connected">Live sessions</option>
			        </select>
			        <button class="button" data-role="pairing-refresh-links" type="button">Refresh connections</button>
			      </div>
			    </div>
			    <div class="pairing-workspace-status muted-inline" data-role="pairing-links-status" role="status" aria-live="polite" aria-atomic="true">Choose Trusted associations or Live sessions.</div>
			    <div data-role="pairing-links-partners"><div class="muted-inline">No connection view loaded.</div></div>
			  </section>

			  <section class="pairing-workspace" data-pairing-workspace="topology" aria-labelledby="pairing-topology-heading" hidden>
			    <div class="pairing-workspace-heading">
			      <div><h3 id="pairing-topology-heading">Topology browser</h3><p class="muted-inline">Read-only snapshots from a current connected session. Browsing never reconnects or mutates trust.</p></div>
			      <button class="button" data-role="pairing-refresh-topology-peers" type="button">Refresh connected sessions</button>
			    </div>
			    <div class="pairing-workspace-status muted-inline" data-role="pairing-topology-status" role="status" aria-live="polite" aria-atomic="true">No live session selected.</div>
			    <div data-role="pairing-topology-peers"><div class="muted-inline">No live session. Open Connections to reconnect.</div></div>
			    <h4>Lazy topology snapshot</h4>
			    <div data-role="pairing-topology-tree" class="pairing-topology-tree"><div class="muted-inline">Select a connected peer to load a read-only topology snapshot.</div></div>
			  </section>
			</section>
            <div class="meta" data-role="stream-status">Stream idle</div>
            <div class="meta" data-role="meta">Waiting for bootstrap...</div>
          </main>
        </div>
      </div>
    `;
    if (semanticCards !== undefined) {
      this.querySelector('[data-role="semantic-list"]').innerHTML = semanticCards;
      this._showSemanticPager();
      this.querySelector('[data-role="semantic-notice"]').textContent =
        "Showing historical last valid contributions. Refresh pending.";
    }
  }

  // ---------------------------------------------------------------------
  // M5_PORTAL — ebus_standard L7 consumer UI
  //
  // Read-only surface over the in-process mcp/ebusstandard sub-server.
  // Four views:
  //   - services list         → refreshL7Services()
  //   - commands list         → refreshL7Commands(optional pb)
  //   - command detail        → refreshL7Command(id)
  //   - decode sandbox        → submitL7Decode({pb, sb, direction, frame_type, payload_hex})
  //
  // XSS hardening: the decode sandbox writes user-controlled bytes into
  // the output element via textContent, NEVER innerHTML. Catalog-derived
  // strings (service/command names) use escapeHtml() before being placed
  // in innerHTML templates.
  //
  // Open-enum fail-closed (M4b2 §4.3): unknown safety_class, direction,
  // and frame_type values render with an 'unknown' fallback label while
  // still showing the raw value as evidence.
  // ---------------------------------------------------------------------

  async refreshL7Services() {
    const body = this.querySelector('[data-role="l7-services-body"]');
    if (!body) return;
    try {
      const reply = await this._callNativeMethod("standard_services", {});
      if (reply.errors) {
        body.innerHTML = this._l7Failure(reply);
        return;
      }
      const services = reply.data?.services || [];
      if (services.length === 0) {
        body.innerHTML = '<div class="muted-inline">No services in catalog.</div>';
        return;
      }
      const rows = services.map((svc) => {
        const pb = escapeHtml(svc.pb);
        const name = escapeHtml(svc.name || "unknown");
        const desc = escapeHtml(svc.description || "");
        const count = escapeHtml(svc.command_count);
        return `<tr><td>0x${Number(svc.pb).toString(16).padStart(2, "0")}</td><td>${name}</td><td>${desc}</td><td>${count}</td></tr>`;
      }).join("");
      body.innerHTML = `<table class="table"><thead><tr><th>PB</th><th>Name</th><th>Description</th><th>Commands</th></tr></thead><tbody>${rows}</tbody></table>`;
    } catch (err) {
      body.innerHTML = `<div class="error">${escapeHtml(String(err))}</div>`;
    }
  }

  async refreshL7Commands(pb) {
    const body = this.querySelector('[data-role="l7-commands-body"]');
    if (!body) return;
    // pb is the operator's checked token: decimal, or hex with a 0x prefix.
    const args = (pb === undefined || pb === null || pb === "") ? {} : { pb: Number(pb) };
    try {
      const reply = await this._callNativeMethod("standard_commands", args);
      if (reply.errors) {
        body.innerHTML = this._l7Failure(reply);
        return;
      }
      const commands = reply.data?.commands || [];
      if (commands.length === 0) {
        body.innerHTML = '<div class="muted-inline">No commands match.</div>';
        return;
      }
      const rows = commands.map((cmd) => {
        const id = escapeHtml(cmd.id || "");
        const name = escapeHtml(cmd.name || "");
        const safety = this._l7SafetyClassLabel(cmd.safety_class);
        const pbHex = `0x${Number(cmd.pb).toString(16).padStart(2, "0")}`;
        const sbHex = `0x${Number(cmd.sb).toString(16).padStart(2, "0")}`;
        return `<tr><td>${id}</td><td>${name}</td><td>${escapeHtml(pbHex)}</td><td>${escapeHtml(sbHex)}</td><td>${safety}</td></tr>`;
      }).join("");
      body.innerHTML = `<table class="table"><thead><tr><th>ID</th><th>Name</th><th>PB</th><th>SB</th><th>Safety</th></tr></thead><tbody>${rows}</tbody></table>`;
    } catch (err) {
      body.innerHTML = `<div class="error">${escapeHtml(String(err))}</div>`;
    }
  }

  async refreshL7Command(id) {
    const body = this.querySelector('[data-role="l7-command-body"]');
    if (!body) return;
    if (!id) {
      body.innerHTML = '<div class="muted-inline">Enter a command id.</div>';
      return;
    }
    try {
      const reply = await this._callNativeMethod("standard_command", { id });
      if (reply.errors) {
        body.innerHTML = this._l7Failure(reply);
        return;
      }
      const cmd = reply.data?.command || null;
      if (!cmd) {
        body.innerHTML = '<div class="muted-inline">Command not found.</div>';
        return;
      }
      const identity = cmd.identity || {};
      const safety = this._l7SafetyClassLabel(cmd.safety_class);
      const direction = this._l7DirectionLabel(identity.direction);
      const frame_type = this._l7FrameTypeLabel(identity.telegram_class);
      const req = Array.isArray(cmd.request) ? cmd.request : [];
      const resp2 = Array.isArray(cmd.response) ? cmd.response : [];
      const paramRow = (p, role) =>
        `<tr><td>${escapeHtml(role)}</td><td>${escapeHtml(p.name || "")}</td><td>${escapeHtml(p.type || "")}</td><td>${escapeHtml(p.description || "")}</td></tr>`;
      const paramRows = req.map((p) => paramRow(p, "request")).concat(resp2.map((p) => paramRow(p, "response"))).join("");
      const paramTable = paramRows
        ? `<table class="table"><thead><tr><th>Role</th><th>Name</th><th>Type</th><th>Description</th></tr></thead><tbody>${paramRows}</tbody></table>`
        : '<div class="muted-inline">No parameters documented.</div>';
      body.innerHTML = `
        <dl class="meta-list">
          <dt>ID</dt><dd>${escapeHtml(cmd.id || "")}</dd>
          <dt>Name</dt><dd>${escapeHtml(cmd.name || "")}</dd>
          <dt>Description</dt><dd>${escapeHtml(cmd.description || "")}</dd>
          <dt>Safety class</dt><dd>${safety}</dd>
          <dt>Direction</dt><dd>${direction}</dd>
          <dt>Frame type</dt><dd>${frame_type}</dd>
          <dt>PB / SB</dt><dd>0x${escapeHtml(Number(identity.pb || 0).toString(16).padStart(2, "0"))} / 0x${escapeHtml(Number(identity.sb || 0).toString(16).padStart(2, "0"))}</dd>
        </dl>
        ${paramTable}
      `;
    } catch (err) {
      body.innerHTML = `<div class="error">${escapeHtml(String(err))}</div>`;
    }
  }

  async submitL7Decode(input) {
    const output = this.querySelector('[data-role="l7-decode-output"]');
    const status = this.querySelector('[data-role="l7-decode-status"]');
    if (status) status.textContent = "Decoding...";
    const args = {};
    if (input) {
      for (const name of ["pb", "sb"]) {
        if (input[name] !== undefined && input[name] !== null && input[name] !== "") args[name] = Number(input[name]);
      }
      for (const name of ["direction", "frame_type", "payload_hex"]) {
        if (input[name] !== undefined && input[name] !== null) args[name] = String(input[name]);
      }
    }
    try {
      const reply = await this._callNativeMethod("standard_decode", args);
      if (reply.errors) {
        const failure = reply.errors[0];
        if (status) status.textContent = `${failure.code || failure.extensions?.code || "ERROR"}: ${nativeFailure(reply)}`;
        if (output) {
          // CRITICAL: user-controlled error.message is rendered via
          // textContent — never innerHTML. This is load-bearing XSS
          // hardening for the decode sandbox and is enforced by the
          // l7-catalog.test.mjs audit-log assertions.
          output.textContent = nativeFailure(reply);
        }
        return;
      }
      const data = reply.data || {};
      if (status) status.textContent = `OK — ${data.command_id || "unknown command"} (${data.validity || "?"})`;
      if (output) {
        // The decode response contains raw_bytes + optional decoded_repr,
        // both of which can reflect wire payloads chosen by an attacker.
        // textContent is the entire sink for this data — no HTML parsing,
        // no innerHTML, no template interpolation.
        const rawBytes = Array.isArray(data.raw_bytes)
          ? data.raw_bytes.map((b) => Number(b).toString(16).padStart(2, "0")).join(" ")
          : "";
        const decodedRepr = typeof data.decoded_repr === "string" ? data.decoded_repr : "";
        const parts = [
          `command_id: ${data.command_id || "unknown"}`,
          `validity: ${data.validity || "unknown"}`,
          `raw_bytes: ${rawBytes}`,
        ];
        if (decodedRepr) parts.push(`decoded: ${decodedRepr}`);
        output.textContent = parts.join("\n");
      }
    } catch (err) {
      if (status) status.textContent = `Error: ${err}`;
      if (output) output.textContent = String(err);
    }
  }

  _l7Failure(reply) {
    const failure = reply.errors[0];
    return `<div class="error">${escapeHtml(failure.code || failure.extensions?.code || "ERROR")}: ${escapeHtml(nativeFailure(reply))}</div>`;
  }

  // _l7SafetyClassLabel maps a safety_class open-enum value to a labeled
  // HTML pill. Unknown values render with an "unknown" fallback per
  // M4b2 §4.3 fail-closed consumer rule, while still showing the raw
  // value as evidence (escapeHtml-wrapped).
  _l7SafetyClassLabel(value) {
    const known = {
      read_only_safe: "safe",
      write_controlled: "controlled",
      frontier_experimental: "experimental",
      prohibited: "prohibited",
    };
    const raw = typeof value === "string" ? value : "";
    const label = known[raw];
    if (label) {
      return `<span class="pill safety-${escapeHtml(raw)}">${escapeHtml(label)}</span> <span class="muted-inline">${escapeHtml(raw)}</span>`;
    }
    return `<span class="pill safety-unknown">unknown</span> <span class="muted-inline">${escapeHtml(raw || "(empty)")}</span>`;
  }

  _l7DirectionLabel(value) {
    const raw = typeof value === "string" ? value : "";
    if (L7_DECODE_DIRECTIONS.has(raw)) {
      return `<span class="pill">${escapeHtml(raw)}</span>`;
    }
    return `<span class="pill pill-unknown">unknown</span> <span class="muted-inline">${escapeHtml(raw || "(empty)")}</span>`;
  }

  _l7FrameTypeLabel(value) {
    const raw = typeof value === "string" ? value : "";
    if (L7_DECODE_FRAME_TYPES.has(raw)) {
      return `<span class="pill">${escapeHtml(raw)}</span>`;
    }
    return `<span class="pill pill-unknown">unknown</span> <span class="muted-inline">${escapeHtml(raw || "(empty)")}</span>`;
  }

  // ---------------------------------------------------------------------
  // M3_PORTAL — Vaillant B503 pane (issue #521)
  //
  // Read-only surface over these native methods of the driver that serves
  // them, found by local name in the tree and called in its namespace:
  //   - vaillant_capabilities      (availability gate)
  //   - vaillant_errors            (Errors tab: first_active_error + 5 slots)
  //   - vaillant_service_current    (Service tab: same shape)
  //   - vaillant_live_monitor       (Live-Monitor tab: enable/read/disable)
  //
  // Plan invariants enforced in this file:
  //   AD02 — no install-write UI; this pane never contains 'clear',
  //          'delete', or 'reset' text. The paired test asserts this.
  //   AD06 — no feature flag reveals install-writes; the code paths for
  //          any such affordance are not present.
  //   AD14 — EXPIRED never surfaces; sanitize via GraphQL resolver maps
  //          EXPIRED → SESSION_BUSY server-side. We render whatever reason
  //          the server returns.
  //
  // Live-monitor auto-disable: the issuer token is captured on enable and
  // fired back as a disable call whenever the operator navigates away from
  // the pane (activateSection hook) or toggles to another tab after the
  // live-monitor session went active.
  // ---------------------------------------------------------------------

  async _gqlRequest(query, variables, options) {
    const endpoint = bootstrapEndpoint(this._graphqlEndpoint);
    if (!endpoint) throw new Error("GraphQL endpoint unavailable");
    const body = JSON.stringify({ query, variables: variables || {} });
    const request = {
      method: "POST",
      headers: { "content-type": "application/json", "accept": "application/json" },
      body,
    };
    if (options?.signal) request.signal = options.signal;
    const resp = await fetch(endpoint, request);
    return resp.json();
  }

  // Finds the key of a native member by its local name and kind. The tree is
  // read from the installation root and then once for all driver instances, so
  // the page knows neither a driver nor a path. A key outlives the driver's
  // generation; it is kept until a call through it fails.
  async _nativeMethodKey(local, options, kind = "method") {
    const held = () => (kind === "method" ? this._nativeMethodKeys?.get(local)
      : this._nativeMethodKeys && this._nativeOtherKeys?.get(`${kind} ${local}`));
    const known = held();
    if (known) return known;
    const read = async (query, variables) => {
      const env = await this._gqlRequest(query, variables, options);
      if (env?.errors?.length) throw new Error(env.errors[0].message || "tree request failed");
      return env?.data || {};
    };
    const root = await read("query NativeInstances { tree_list { entries { node { descriptor { ref } } } } }");
    const refs = (root.tree_list?.entries || []).map((entry) => entry.node?.descriptor?.ref).filter(Boolean);
    const keys = new Map();
    const others = new Map();
    const list = [];
    const attributes = new Map();
    if (refs.length) {
      const member = "descriptor { withdrawn key { namespace instance node local } }";
      const fields = refs.map((_, i) => `n${i}: tree_list(node: $n${i}) { entries { method { ${member} } attribute { ${member} } stream { ${member} } } }`);
      const pages = await read(
        `query NativeMethods(${refs.map((_, i) => `$n${i}: String`).join(", ")}) { ${fields.join(" ")} }`,
        Object.fromEntries(refs.map((ref, i) => [`n${i}`, ref])),
      );
      for (const [i] of refs.entries()) {
        for (const entry of pages[`n${i}`]?.entries || []) {
          for (const entryKind of ["method", "attribute", "stream"]) {
            const found = entry[entryKind]?.descriptor;
            if (!found?.key || found.withdrawn) continue;
            if (entryKind === "attribute") attributes.set(found.key.local, [...(attributes.get(found.key.local) ?? []), found.key]);
            if (entryKind === "method") {
              list.push(found.key);
              if (!keys.has(found.key.local)) keys.set(found.key.local, found.key);
            } else if (!others.has(`${entryKind} ${found.key.local}`)) {
              others.set(`${entryKind} ${found.key.local}`, found.key);
            }
          }
        }
      }
    }
    // A method stays with the instance that held it for as long as that instance
    // lists it, so a driver that joins does not take over the calls.
    for (const [name, prior] of this._nativeHeldKeys ?? []) {
      const listed = list.find((key) => key.local === name && key.node === prior.node && sameDriverInstance(key, prior));
      if (listed) keys.set(name, listed);
    }
    this._nativeHeldKeys = keys;
    this._nativeMethodKeys = keys;
    this._nativeOtherKeys = others;
    this._nativeMethodList = list;
    this._nativeAttributeKeys = attributes;
    const key = held();
    if (!key) throw new Error(NO_HOSTED_DRIVER);
    return key;
  }

  // Reads a native attribute and returns its JSON value.
  async _readNativeAttribute(local, options) {
    return this._readNativeKey(await this._nativeMethodKey(local, options, "attribute"), options);
  }

  async _readNativeKey(key, options) {
    if (!/^[a-z][a-z0-9_]*$/.test(key.namespace)) throw new Error("namespace has no GraphQL name");
    const field = `${key.namespace}_read`;
    const env = await this._gqlRequest(
      `query NativeRead($key: member_key_input!) { ${field}(key: $key) { value { status encoded } } }`,
      { key },
      options,
    );
    const value = env?.data?.[field]?.value;
    if (env?.errors?.length || typeof value?.encoded !== "string") {
      this._nativeMethodKeys = undefined;
      throw new Error(env?.errors?.[0]?.message || value?.status || "native attribute returned no value");
    }
    return decodeNativeJSON(value.encoded);
  }

  // Reads the device list of every hosted driver that serves one. The drivers
  // are listed again, so that one that started later is found.
  async _readDriverDevices() {
    const invalidation = this._targetListInvalidation;
    this._nativeMethodKeys = undefined;
    try {
      await this._nativeMethodKey("query.devices", undefined, "attribute");
    } catch (err) {
      if (err.message !== NO_HOSTED_DRIVER || this._qualifiedTargetKey || this._targetDevices().some((device) => device.driver)) {
        this._invalidateTargetDeviceList();
      }
      if (err.message !== NO_HOSTED_DRIVER) throw err;
      return { devices: [], failed: [] };
    }
    const keys = this._nativeAttributeKeys.get("query.devices");
    // The error page sends its calls to one driver instance, so only the
    // devices of that instance are targets there.
    const checker = this._nativeHeldKeys.get(TARGET_CHECK_METHOD);
    const reads = await Promise.allSettled(keys.map((key) => this._readNativeKey(key)));
    const targetListOK = checker && keys.some((key, index) => sameDriverInstance(key, checker)
      && reads[index].status === "fulfilled" && Array.isArray(reads[index].value));
    if (!targetListOK && (checker || this._qualifiedTargetKey || this._targetDevices().some((device) => device.driver))) {
      this._invalidateTargetDeviceList();
    }
    const served = reads.filter((read) => read.status === "fulfilled");
    if (!served.length) throw reads[0].reason;
    const devices = reads.flatMap((read, index) => (Array.isArray(read.value) ? read.value : [])
      .map((device) => ({
        ...device, driver: keys[index].namespace, instance: keys[index].instance,
        errorTarget: checker?.namespace === keys[index].namespace && checker.instance === keys[index].instance,
      })));
    const failed = keys.filter((key, index) => reads[index].status === "rejected")
      .map((key) => `${key.namespace}/${key.instance}`);
    if (targetListOK && this._targetListUnavailable && invalidation === this._targetListInvalidation) {
      this._targetListUnavailable = false;
      this.projectionDevices = devices;
      this._refreshVaillantB503TargetPicker();
    } else if (targetListOK && this._targetListLeft(checker)) {
      this._replaceTargetDevices(devices);
    }
    return { devices, failed };
  }

  // Whether the target picker lists the devices of an instance other than the
  // one with this key.
  _targetListLeft(key) {
    const listed = this._targetDevices().find((device) => device.driver);
    return Boolean(listed) && !sameDriverInstance(key, { namespace: listed.driver, instance: listed.instance });
  }

  // Another instance serves the error page now. Its devices replace the list,
  // and neither the selected address nor a pending reply carries over to it.
  _replaceTargetDevices(devices) {
    this.projectionDevices = devices;
    this.populateProjectionDeviceOptions();
    this._beginTargetQualification(null, "TARGET_CHANGED");
    void this.loadAllProjectionPlanes();
  }

  _invalidateTargetDeviceList() {
    this._targetListUnavailable = true;
    this._targetReselectionRequired = true;
    this._targetListInvalidation = (this._targetListInvalidation || 0) + 1;
    this._qualifiedTargetKey = undefined;
    this._targetHistoryCache = undefined;
    this._vaillantB503SessionState = undefined;
    this._vaillantB503SessionOwned = undefined;
    this._projectionLoadGeneration = (this._projectionLoadGeneration || 0) + 1;
    this._beginTargetQualification(null, "TARGET_LIST_UNAVAILABLE");
  }

  // Reads every current resource of the shared graph.
  async _readGraphResources() {
    const endpoint = this._semanticGraphqlEndpoint;
    if (!semanticEndpoint(endpoint)) throw new Error("semantic graph unavailable");
    const resources = [];
    let partial = false;
    let cut;
    let next;
    do {
      const page = await readPortalGraph(endpoint, "semantic_resources", { page_size: PORTAL_GRAPH_PAGE_SIZE, ...(next ? { cut_id: cut, page_token: next } : {}) });
      if (!Array.isArray(page.resources)) throw new Error("inconsistent graph read");
      resources.push(...page.resources);
      partial ||= graphPartial({ ...page, next_page: undefined });
      cut = page.cut_id;
      next = page.next_page;
    } while (next);
    return { resources, partial };
  }

  // Reads what the device and projection pages list. A side that cannot be read
  // is reported beside the other one.
  async _readPortalDevices() {
    const [drivers, graph] = await Promise.allSettled([this._readDriverDevices(), this._readGraphResources()]);
    if (drivers.status === "rejected" && graph.status === "rejected") throw graph.reason;
    return {
      devices: drivers.status === "fulfilled" ? drivers.value.devices : [],
      resources: graph.status === "fulfilled" ? graph.value.resources : [],
      missing: [
        ...(drivers.status === "rejected" ? ["Driver device lists unavailable."]
          : drivers.value.failed.map((name) => `Driver device list unavailable: ${name}.`)),
        ...(graph.status === "rejected" ? ["Shared graph resources unavailable."]
          : graph.value.partial ? ["Partial — some shared graph resources are not shown."] : []),
      ],
    };
  }

  // Calls a native method and returns its JSON result as `data`, or its failure
  // as the first of `errors`.
  // A target is checked at one driver instance, and the later calls for it go to
  // that instance or nowhere. A session token is good only at the instance that
  // issued it, so the calls about that session go there instead.
  async _callNativeMethod(local, args, options) {
    const targeted = args && "target_address" in args;
    const invalidation = this._targetListInvalidation;
    const token = this._sessionToken(args, options);
    const session = token ? this._sessionIssuers?.get(token) : undefined;
    const cleanup = session && args.target_address === session.target &&
      ((args.action === "disable" && args.issuer_token) || options?.cleanupToken);
    const needsReselection = () => targeted && !cleanup &&
      (this._targetReselectionRequired || invalidation !== this._targetListInvalidation);
    const targetChanged = { errors: [{ message: "Device selection is invalid. Select the target again." }] };
    if (needsReselection()) return targetChanged;
    let key = await this._nativeMethodKey(local, options);
    if (needsReselection()) return targetChanged;
    if (session) {
      if (!sameDriverInstance(key, session.key)) {
        key = this._nativeMethodList?.find((listed) => listed.local === local && sameDriverInstance(listed, session.key));
      }
      if (!key) {
        this._nativeMethodKeys = undefined;
        return { errors: [{ message: "The driver that holds this session is not listed." }] };
      }
    } else if (targeted && this._targetListLeft(key)) {
      // The picker still shows another instance. Nothing is sent; reading the
      // lists again replaces them and drops the selection.
      await this._readDriverDevices().catch(() => {});
      return { errors: [{ message: "Another driver instance serves this page now. Select the target again." }] };
    } else if (options?.qualifiesTarget) {
      this._qualifiedTargetKey = key;
    } else if (local !== TARGET_CHECK_METHOD && targeted
      && this._qualifiedTargetKey && !sameDriverInstance(key, this._qualifiedTargetKey)) {
      return { errors: [{ message: "The driver that checked this target is not listed. Select the target again." }] };
    }
    const reply = await this._invokeNativeMethod(key, args, options);
    if (reply.errors) return reply;
    const { data } = reply;
    if (data?.error) return { errors: [data.error] };
    if (args?.action === "enable" && typeof data?.issuer_token === "string" && data.issuer_token !== "") {
      (this._sessionIssuers ??= new Map()).set(data.issuer_token, { key, target: args.target_address, invalidation });
    }
    // An ended session no longer draws the reads of its target. Its token
    // still goes to its issuer only.
    if (session && (data?.disabled === true
      || (options?.readsSession && data?.owned === false && (data.state === "Idle" || data.state === "Disabled")))) {
      session.ended = true;
    }
    return { data };
  }

  // Returns the token of the session that a call is about: the one it carries,
  // or the latest open one of its target when it reads that session.
  _sessionToken(args, options) {
    if (args?.issuer_token) return args.issuer_token;
    if (options?.cleanupToken) return options.cleanupToken;
    if (args?.action !== "read" && !options?.readsSession) return undefined;
    return [...(this._sessionIssuers ?? [])]
      .findLast(([, session]) => !session.ended && session.target === args.target_address &&
        session.invalidation === this._targetListInvalidation)?.[0];
  }

  // Sends one native call. `data` is the JSON result that the method returned and
  // `error` the failure it reported beside that result.
  async _invokeNativeMethod(key, args, options) {
    if (!/^[a-z][a-z0-9_]*$/.test(key.namespace)) throw new Error("namespace has no GraphQL name");
    const field = `${key.namespace}_call`;
    const input = btoa(String.fromCharCode(...new TextEncoder().encode(JSON.stringify(args))));
    const env = await this._gqlRequest(
      `mutation NativeCall($key: member_key_input!, $input: String) { ${field}(key: $key, input: $input) { native error } }`,
      { key, input },
      options,
    );
    const result = env?.data?.[field];
    if (env?.errors?.length || !result) {
      this._nativeMethodKeys = undefined;
      return { errors: env?.errors?.length ? env.errors : [{ message: "native method returned no result" }] };
    }
    if (typeof result.native !== "string") return { errors: [{ message: result.error || "native method failed" }] };
    return { data: decodeNativeJSON(result.native), error: result.error };
  }

  bindVaillantB503Events() {
    // The tab bar + inner buttons are rendered dynamically inside the
    // pane body, so delegation happens in renderVaillantB503Pane which
    // attaches listeners at render time (querySelector-by-data-role).
    // Nothing to wire eagerly at boot — the nav click invokes
    // activateSection → refreshVaillantB503Capability → renderVaillantB503Pane.
  }

  _vaillantB503Target() {
    // The canonical target belongs to the pane state. A projection card can
    // navigate here while a previously-rendered, now-hidden picker is still
    // in the DOM; that stale control must not override the card target.
    const raw = this._vaillantB503TargetAddress;
    if (raw === "" || raw === null || raw === undefined) return null;
    const value = Number(raw);
    return Number.isInteger(value) && value >= 0 && value <= 255 ? value : null;
  }

  _vaillantB503RequestContext() {
    return { epoch: this._vaillantB503Epoch || 0, target: this._vaillantB503Target() };
  }

  _isCurrentVaillantB503Context(context) {
    return Boolean(context) && context.epoch === (this._vaillantB503Epoch || 0) && context.target === this._vaillantB503Target();
  }

  // The listed devices that the error page can address.
  _targetDevices() {
    if (this._targetListUnavailable) return [];
    return (Array.isArray(this.projectionDevices) ? this.projectionDevices : []).filter((device) => device.errorTarget !== false);
  }

  _vaillantB503TargetOptions() {
    const devices = this._targetDevices();
    const selected = this._vaillantB503Target();
    const defaultOption = this._targetReselectionRequired
      ? '<option value="unselected" disabled selected>Select a target</option><option value="">Configured default</option>'
      : selected === null ? '<option value="" selected>Configured default</option>' : '<option value="">Configured default</option>';
    const deviceOptions = devices.map((device) => {
      const address = Number(device.address);
      if (!Number.isInteger(address) || address < 0 || address > 255) return "";
      const label = device.display_name || device.device_id || formatAddress(address);
      return `<option value="${address}"${address === selected ? " selected" : ""}>${escapeHtml(`${label} (${formatAddress(address)})`)}</option>`;
    }).join("");
	const selectedPresent = selected !== null && devices.some((device) => Number(device.address) === selected);
	const retainedSelected = selected !== null && !selectedPresent
	  ? `<option value="${selected}" selected>${escapeHtml(`Previously selected (${formatAddress(selected)})`)}</option>`
	  : "";
    // A null target is a real configured-default request, even when discovery
    // has no alternative addresses. Do not claim that no target is selected
    // while reads or a live-monitor operation resolve to that default.
    return `${defaultOption}${retainedSelected}${deviceOptions}`;
  }

  _refreshVaillantB503TargetPicker() {
    const picker = this.querySelector('[data-role="vaillant-b503-target"]');
    if (!picker) return;
    const hasTargets = this._targetDevices()
      .some((device) => Number.isInteger(Number(device.address)) && Number(device.address) >= 0 && Number(device.address) <= 255);
    picker.innerHTML = this._vaillantB503TargetOptions();
    picker.disabled = this._targetReselectionRequired ? this._targetListUnavailable : !hasTargets && this._vaillantB503Target() === null;
    picker.value = this._targetReselectionRequired ? "unselected" : this._vaillantB503Target() === null ? "" : String(this._vaillantB503Target());
  }

  _beginVaillantB503TargetQualification(target) {
    return this._beginTargetQualification(target);
  }

  // Drops what belongs to the earlier selection and shows the pane in `state`.
  _beginTargetQualification(target, state = "PENDING") {
	this._invalidateVaillantB503CapabilityRequests();
	this._invalidateVaillantB503SessionStatusRequests();
    this._vaillantB503ConfirmedCleanupContext = undefined;
    this._vaillantB503Epoch = (this._vaillantB503Epoch || 0) + 1;
    this._vaillantB503TargetAddress = target;
    // Publish the target-bound pending state before any cleanup/probe await so
    // old controls, including those hidden behind projection navigation, cannot
    // send an operation against the newly selected unqualified target.
    this._vaillantB503CapabilityReason = state;
    this.renderVaillantB503Pane(state);
    return this._vaillantB503RequestContext();
  }

  _reprobeVaillantB503CapabilityAfterCleanup(context) {
    // Target qualification must not wait for a cleanup request that may never
    // settle. When that detached request does close the old session, invalidate
    // the earlier SESSION_BUSY result and probe only the same current target.
    if (!this._isCurrentVaillantB503Context(context) || this._vaillantB503CapabilityReason !== "SESSION_BUSY") return;
    this._vaillantB503ConfirmedCleanupContext = undefined;
    const reprobe = this._beginVaillantB503TargetQualification(context.target);
    void this.refreshVaillantB503Capability(reprobe);
  }

  _recordVaillantB503ConfirmedCleanup(context) {
    // Cleanup and the initial target probe are deliberately unordered. Keep
    // confirmation only for this exact current qualification; a later busy
    // response can then consume it without waiting for any cleanup request.
    if (!this._isCurrentVaillantB503Context(context)) return;
    this._vaillantB503ConfirmedCleanupContext = context;
    this._reprobeVaillantB503CapabilityAfterCleanup(context);
  }

  async changeVaillantB503Target() {
    const previous = this._vaillantB503TargetAddress;
    // Read the current, visible picker exactly at its change event, then
    // publish that value as the pane's canonical target for every request.
    const select = this.querySelector('[data-role="vaillant-b503-target"]');
    const raw = select ? String(select.value ?? "").trim() : "";
    const parsed = Number(raw);
    const next = raw !== "" && Number.isInteger(parsed) && parsed >= 0 && parsed <= 255 ? parsed : null;
    if (this._targetReselectionRequired) {
      if (this._targetListUnavailable || !select ||
          (raw !== "" && (next === null || !this._targetDevices().some((device) => Number(device.address) === next)))) return;
      this._targetReselectionRequired = false;
    } else if (next === previous) return;
    const qualification = this._beginVaillantB503TargetQualification(next);
    // A target change invalidates every target-bound response before any new
    // request starts. If the old target completed enable concurrently, its
    // result handler uses its captured context to issue an immediate disable.
    // Cleanup is token-pair serialized but intentionally detached from the
    // qualification path: an unresponsive old session must not leave the new
    // target in PENDING forever.  Yield once so a rapid newer selection can
    // supersede this capability probe before it begins.
    void this.handleVaillantB503NavAway(previous).then((disabled) => {
      if (disabled) this._recordVaillantB503ConfirmedCleanup(qualification);
    });
    await Promise.resolve();
    // Keep an unconfirmed old-target token so a later explicit navigation or
    // target cleanup can retry. handleVaillantB503NavAway clears it only after
    // GraphQL confirms disabled=true.
    if (!this._isCurrentVaillantB503Context(qualification)) return;
    await this.refreshVaillantB503Capability(qualification);
  }

  async openVaillantB503ProjectionTarget(target) {
    if (this._targetReselectionRequired) {
      if (!this._targetDevices().some((device) => Number(device.address) === target)) return;
      this._targetReselectionRequired = false;
    }
    const previous = this._vaillantB503Target();
    if (target === previous) {
      this.activateSection("section-vaillant-b503");
      return;
    }
    const qualification = this._beginVaillantB503TargetQualification(target);
	this._vaillantB503QualificationStarting = true;
	try {
	  this.activateSection("section-vaillant-b503");
	} finally {
	  this._vaillantB503QualificationStarting = false;
	}
    void this.handleVaillantB503NavAway(previous).then((disabled) => {
      if (disabled) this._recordVaillantB503ConfirmedCleanup(qualification);
    });
    await Promise.resolve();
    if (!this._isCurrentVaillantB503Context(qualification)) return;
    await this.refreshVaillantB503Capability(qualification);
  }

  async refreshVaillantB503Capability(requestContext) {
    if (this._targetReselectionRequired) return;
    const body = this.querySelector('[data-role="vaillant-b503-body"]');
    const context = requestContext || this._vaillantB503RequestContext();
	const active = this._vaillantB503CapabilityInFlight;
	if (active) active.cancel();
	const requestVersion = (this._vaillantB503CapabilityRequestVersion || 0) + 1;
	this._vaillantB503CapabilityRequestVersion = requestVersion;
	const controller = typeof AbortController === "function" ? new AbortController() : null;
	let resolveBounded;
	let settled = false;
	const finish = (result) => {
	  if (settled) return;
	  settled = true;
	  clearTimeout(timeout);
	  resolveBounded(result);
	};
	const bounded = new Promise((resolve) => { resolveBounded = resolve; });
	const timeout = setTimeout(() => {
	  if (controller) controller.abort();
	  finish({ error: new Error("B503 capability request timed out") });
	}, vaillantB503CapabilityTimeoutMs);
	const inFlight = {
	  requestVersion,
	  context,
	  promise: bounded,
	  cancel: () => {
	    if (controller) controller.abort();
	    finish({ cancelled: true });
	  },
	};
	this._vaillantB503CapabilityInFlight = inFlight;
	Promise.resolve(this._callNativeMethod(
	  "vaillant_capabilities",
	  { target_address: context.target },
	  { signal: controller?.signal, qualifiesTarget: true },
	)).then(
	  (env) => finish({ env }),
	  (error) => finish({ error }),
	);
    let reason = "UNKNOWN";
    try {
	  const result = await inFlight.promise;
	  if (result.cancelled) return;
	  const env = result.env;
      const cap = env && env.data && env.data.vaillant_b503;
      if (cap && typeof cap.reason === "string") {
        reason = cap.reason;
      }
    } catch (err) {
      // Network failure: render as UNKNOWN. No retry loop; the operator
      // can click the nav entry again to retry.
      reason = "UNKNOWN";
	} finally {
	  if (this._vaillantB503CapabilityInFlight === inFlight) this._vaillantB503CapabilityInFlight = undefined;
    }
    if (!this._isCurrentVaillantB503Context(context) || requestVersion !== this._vaillantB503CapabilityRequestVersion) return;
    this._vaillantB503CapabilityReason = reason;
    this.renderVaillantB503Pane(reason, body);
    const confirmed = this._vaillantB503ConfirmedCleanupContext;
    if (confirmed && confirmed.epoch === context.epoch && confirmed.target === context.target) {
      this._reprobeVaillantB503CapabilityAfterCleanup(context);
    }
  }

	_invalidateVaillantB503CapabilityRequests() {
	  this._vaillantB503CapabilityRequestVersion = (this._vaillantB503CapabilityRequestVersion || 0) + 1;
	  const active = this._vaillantB503CapabilityInFlight;
	  if (active) active.cancel();
	  this._vaillantB503CapabilityInFlight = undefined;
	}

  async _requalifyVaillantB503CapabilityAfterLifecycle(context, refreshSession) {
	if (this._targetReselectionRequired || !this._isCurrentVaillantB503Context(context)) return false;
	// A successful lifecycle operation or observed owner transition can make a
	// cached AVAILABLE result stale immediately. Publish the conservative state
	// before awaiting either follow-up query so general tabs and Enable cannot
	// issue predictable cleanup-fenced requests.
	this._vaillantB503CapabilityReason = "UNKNOWN";
	this.renderVaillantB503Pane("UNKNOWN");
	if (refreshSession) await this.refreshVaillantLiveMonitorSession();
	if (!this._isCurrentVaillantB503Context(context)) return false;
	await this.refreshVaillantB503Capability(context);
	return this._isCurrentVaillantB503Context(context);
  }

  renderVaillantB503Pane(reason, bodyEl) {
    const body = bodyEl || this.querySelector('[data-role="vaillant-b503-body"]');
    if (!body) return;
    const sanitized = typeof reason === "string" ? reason : "UNKNOWN";
    const hasTargets = this._targetDevices()
      .some((device) => Number.isInteger(Number(device.address)) && Number(device.address) >= 0 && Number(device.address) <= 255);
    const pickerDisabled = this._targetReselectionRequired ? this._targetListUnavailable : !hasTargets && this._vaillantB503Target() === null;
    const targetPicker = `<label class="muted-inline">Target <select class="select" data-role="vaillant-b503-target" aria-label="Vaillant B503 target"${pickerDisabled ? " disabled" : ""}>${this._vaillantB503TargetOptions()}</select></label>`;
	const liveTabSelected = (this._vaillantB503ActiveTab || "errors") === "live-monitor";
	const keepRefreshingSessionVisible = sanitized === "UNKNOWN" && liveTabSelected &&
	  this._vaillantB503SessionState === "Refreshing" && this._vaillantB503SessionOwned === true;
	const keepCurrentOwnerControls = sanitized === "UNKNOWN" && liveTabSelected &&
	  this._vaillantB503SessionState === "Active" && this._vaillantB503SessionOwned === true &&
	  typeof this._vaillantB503LiveToken === "string" && this._vaillantB503LiveToken !== "" &&
	  this._vaillantB503LiveTarget === this._vaillantB503Target();
    if (sanitized === "AVAILABLE") {
      const activeTab = this._vaillantB503ActiveTab || "errors";
	  if (activeTab !== "live-monitor") this._stopVaillantB503LiveMonitorSessionPolling();
      body.innerHTML = `
        ${targetPicker}
        <div class="bus-banner bus-state-unavailable" data-testid="b503-install-writes-banner">Installation writes require an admitted action and current authorization. <a id="b503-ad02-tooltip-anchor" href="https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/architecture/runtime-driver-provider-contract-v1.md#installation-writes" aria-label="Installation write safety details">?</a></div>
        <div data-testid="b503-state-available">
        <div class="snapshot-controls" data-role="vaillant-b503-tabs">
          <button class="button" data-role="vaillant-b503-tab-errors" type="button">Errors</button>
          <button class="button" data-role="vaillant-b503-tab-service" type="button">Service</button>
          <button class="button" data-role="vaillant-b503-tab-history" type="button">History</button>
          <button class="button" data-role="vaillant-b503-tab-live-monitor" type="button">Live-Monitor</button>
        </div>
        <div data-role="vaillant-b503-tab-body">
          ${this._vaillantB503TabMarkup(activeTab)}
        </div>
        </div>
      `;
      this._bindVaillantB503TabEvents();
      this._bindVaillantB503ActiveTabEvents(activeTab);
    } else if (sanitized === "TRANSPORT_DOWN") {
	  if (!keepRefreshingSessionVisible) this._stopVaillantB503LiveMonitorSessionPolling();
      body.innerHTML = `
        ${targetPicker}
		${keepRefreshingSessionVisible ? this._vaillantB503SessionStripMarkup() : ""}
        <div class="bus-banner bus-state-unavailable" data-testid="b503-state-transport-down">
          Transport warning: adapter health is down. Retry after transport recovery.
        </div>
      `;
    } else if (sanitized === "SESSION_BUSY") {
	  if (!keepRefreshingSessionVisible) this._stopVaillantB503LiveMonitorSessionPolling();
	  body.innerHTML = `${targetPicker}${keepRefreshingSessionVisible ? this._vaillantB503SessionStripMarkup() : ""}<div class="bus-banner bus-state-unavailable" data-testid="b503-state-session-busy">Session contention: the live-monitor session is busy or changing lifecycle state. Retry when it becomes available.</div>`;
    } else if (sanitized === "NOT_SUPPORTED") {
	  if (!keepRefreshingSessionVisible) this._stopVaillantB503LiveMonitorSessionPolling();
      body.innerHTML = `${targetPicker}${keepRefreshingSessionVisible ? this._vaillantB503SessionStripMarkup() : ""}<div class="muted-inline" data-testid="b503-state-not-supported">Support limitation: this device family does not implement B503.</div>`;
    } else if (sanitized === "PENDING" || sanitized === "TARGET_LIST_UNAVAILABLE") {
	  if (!keepRefreshingSessionVisible) this._stopVaillantB503LiveMonitorSessionPolling();
      const notice = sanitized === "PENDING"
        ? '<div class="muted-inline" data-testid="b503-state-pending" role="status" aria-live="polite">Checking B503 support for the selected target. Operations are unavailable until qualification completes.</div>'
        : '<div class="muted-inline" role="status">Select a target to continue. Reopen this page to refresh the list.</div>';
      body.innerHTML = `${targetPicker}${keepRefreshingSessionVisible ? this._vaillantB503SessionStripMarkup() : ""}${notice}`;
    } else {
	  if (!keepRefreshingSessionVisible && !keepCurrentOwnerControls) this._stopVaillantB503LiveMonitorSessionPolling();
	  const retainedLiveMonitor = keepCurrentOwnerControls
	    ? this._vaillantB503CurrentOwnerUnknownMarkup()
	    : (keepRefreshingSessionVisible ? this._vaillantB503SessionStripMarkup() : "");
	  body.innerHTML = `${targetPicker}${retainedLiveMonitor}<div class="muted-inline" data-testid="b503-state-unknown">Probe failure hint: ${escapeHtml(sanitized)}. Inspect gateway diagnostics and retry.</div>`;
    }
	if (sanitized !== "AVAILABLE") {
	  this._bindVaillantB503TargetEvent();
	  if (keepRefreshingSessionVisible || keepCurrentOwnerControls) this._bindVaillantB503ActiveTabEvents("live-monitor");
	}
  }

  _bindVaillantB503TargetEvent() {
    const target = this.querySelector('[data-role="vaillant-b503-target"]');
    if (target && typeof target.addEventListener === "function") target.addEventListener("change", () => void this.changeVaillantB503Target());
  }

  _vaillantB503TabMarkup(activeTab) {
    if (activeTab === "service") {
      return `
        <div class="snapshot-controls">
          <button class="button" data-role="vaillant-b503-service-refresh" type="button">Refresh</button>
        </div>
        <div data-role="vaillant-b503-service-body">
          <div class="muted-inline">Click Refresh to load current service counters.</div>
        </div>
      `;
    }
    if (activeTab === "history") {
      return `<div class="snapshot-controls"><button class="button" data-role="vaillant-b503-history-refresh" type="button">Refresh</button></div><div data-role="vaillant-b503-history-body" class="muted-inline">Click Refresh to load history.</div>`;
    }
    if (activeTab === "live-monitor") {
      return `
        ${this._vaillantB503SessionStripMarkup()}
        <div class="snapshot-controls">
          <button class="button" data-role="vaillant-b503-live-enable" type="button">Enable</button>
          <button class="button" data-role="vaillant-b503-live-read" type="button">Read</button>
          <button class="button" data-role="vaillant-b503-live-disable" type="button">Disable</button>
        </div>
        <pre class="issue-preview" data-role="vaillant-b503-live-output"></pre>
        <div class="muted-inline" data-role="vaillant-b503-live-status" role="status" aria-live="polite">Idle.</div>
      `;
    }
    // default: errors
    return `
      <div class="snapshot-controls">
        <button class="button" data-role="vaillant-b503-errors-refresh" type="button">Refresh</button>
      </div>
      <div data-role="vaillant-b503-errors-body">
        <div class="muted-inline">Click Refresh to load current errors.</div>
      </div>
    `;
  }

  _vaillantB503SessionStripMarkup() {
	return '<div class="muted-inline" data-role="vaillant-b503-session-strip" data-testid="b503-session-strip" role="status" aria-live="polite"><span data-testid="b503-session-state-label">Session state: loading.</span></div>';
  }

  _vaillantB503CurrentOwnerUnknownMarkup() {
	return `
	  <div data-testid="b503-active-owner-unknown-controls">
	    ${this._vaillantB503SessionStripMarkup()}
	    <div class="snapshot-controls">
	      <button class="button" data-role="vaillant-b503-live-read" type="button">Read</button>
	      <button class="button" data-role="vaillant-b503-live-disable" type="button">Disable</button>
	    </div>
	    <pre class="issue-preview" data-role="vaillant-b503-live-output"></pre>
	    <div class="muted-inline" data-role="vaillant-b503-live-status" role="status" aria-live="polite">Current live-monitor owner retained.</div>
	  </div>
	`;
  }

  _bindVaillantB503TabEvents() {
    const errorsTab = this.querySelector('[data-role="vaillant-b503-tab-errors"]');
    const serviceTab = this.querySelector('[data-role="vaillant-b503-tab-service"]');
    const liveTab = this.querySelector('[data-role="vaillant-b503-tab-live-monitor"]');
    const historyTab = this.querySelector('[data-role="vaillant-b503-tab-history"]');
    this._bindVaillantB503TargetEvent();
    const swap = async (name) => {
      const leavingLive =
        this._vaillantB503ActiveTab === "live-monitor" &&
        name !== "live-monitor" &&
        this._vaillantB503LiveToken;
      if (leavingLive) {
        // Cleanup owns the captured recovery pair, but must never hold the
        // requested tab hostage: _gqlRequest has no transport deadline.
        // handleVaillantB503NavAway retains and recovers the exact pair if a
        // later authoritative session read observes Refreshing.
        void this.handleVaillantB503NavAway();
      }
	  if (this._vaillantB503ActiveTab === "live-monitor" && name !== "live-monitor") {
		this._stopVaillantB503LiveMonitorSessionPolling();
	  }
      this._vaillantB503ActiveTab = name;
      // Re-render the pane body to swap tab contents. The capability
      // reason is cached on the shell instance, so we don't re-fetch.
      this.renderVaillantB503Pane(this._vaillantB503CapabilityReason || "AVAILABLE");
    };
    if (errorsTab && typeof errorsTab.addEventListener === "function") {
      errorsTab.addEventListener("click", () => swap("errors"));
    }
    if (serviceTab && typeof serviceTab.addEventListener === "function") {
      serviceTab.addEventListener("click", () => swap("service"));
    }
    if (liveTab && typeof liveTab.addEventListener === "function") {
      liveTab.addEventListener("click", () => swap("live-monitor"));
    }
    if (historyTab && typeof historyTab.addEventListener === "function") historyTab.addEventListener("click", () => swap("history"));
  }

  _bindVaillantB503ActiveTabEvents(activeTab) {
    if (activeTab === "service") {
      const refresh = this.querySelector('[data-role="vaillant-b503-service-refresh"]');
      if (refresh && typeof refresh.addEventListener === "function") {
        refresh.addEventListener("click", () => this.refreshVaillantServiceCurrent());
      }
      return;
    }
    if (activeTab === "live-monitor") {
      const enable = this.querySelector('[data-role="vaillant-b503-live-enable"]');
      const read = this.querySelector('[data-role="vaillant-b503-live-read"]');
      const disable = this.querySelector('[data-role="vaillant-b503-live-disable"]');
      if (enable && typeof enable.addEventListener === "function") {
        enable.addEventListener("click", () => this.invokeVaillantLiveMonitor("enable"));
      }
      if (read && typeof read.addEventListener === "function") {
        read.addEventListener("click", () => this.invokeVaillantLiveMonitor("read"));
      }
      if (disable && typeof disable.addEventListener === "function") {
        disable.addEventListener("click", () => this.invokeVaillantLiveMonitor("disable"));
      }
      void this.refreshVaillantLiveMonitorSession();
	  this._startVaillantB503LiveMonitorSessionPolling();
      return;
    }
    if (activeTab === "history") {
      const refresh = this.querySelector('[data-role="vaillant-b503-history-refresh"]');
      if (refresh && typeof refresh.addEventListener === "function") refresh.addEventListener("click", () => this.refreshVaillantErrorsHistory());
      return;
    }
    // default: errors
    const refresh = this.querySelector('[data-role="vaillant-b503-errors-refresh"]');
    if (refresh && typeof refresh.addEventListener === "function") {
      refresh.addEventListener("click", () => this.refreshVaillantErrors());
    }
  }

  _renderB503SlotList(bodyEl, payload) {
    if (!bodyEl) return;
    const first = payload && payload.first_active_error !== undefined && payload.first_active_error !== null
      ? String(payload.first_active_error)
      : "—";
    const slots = Array.isArray(payload && payload.slots) ? payload.slots : [];
    const slotCells = slots.map((slot) => {
      const cell = slot === null || slot === undefined ? "—" : String(Number(slot));
      return `<td>${escapeHtml(cell)}</td>`;
    }).join("");
    bodyEl.innerHTML = `
      <dl class="meta-list">
        <dt>First active error</dt><dd>${escapeHtml(first)}</dd>
      </dl>
      <table class="table">
        <thead><tr><th>Slot 0</th><th>Slot 1</th><th>Slot 2</th><th>Slot 3</th><th>Slot 4</th></tr></thead>
        <tbody><tr>${slotCells}</tr></tbody>
      </table>
    `;
  }

  async refreshVaillantErrors() {
    const body = this.querySelector('[data-role="vaillant-b503-errors-body"]');
    if (this._vaillantB503CapabilityReason === "PENDING") return;
    const context = this._vaillantB503RequestContext();
    try {
      const env = await this._callNativeMethod("vaillant_errors", { target_address: context.target });
      if (!this._isCurrentVaillantB503Context(context)) return;
      if (env && env.errors && env.errors.length) {
        if (body) body.innerHTML = `<div class="error">${escapeHtml(env.errors[0].message || "error")}</div>`;
        return;
      }
      const payload = env && env.data;
      this._renderB503SlotList(body, payload || { first_active_error: null, slots: [] });
    } catch (err) {
      if (this._isCurrentVaillantB503Context(context) && body) body.innerHTML = `<div class="error">${escapeHtml(String(err))}</div>`;
    }
  }

  async refreshVaillantServiceCurrent() {
    const body = this.querySelector('[data-role="vaillant-b503-service-body"]');
    if (this._vaillantB503CapabilityReason === "PENDING") return;
    const context = this._vaillantB503RequestContext();
    try {
      const env = await this._callNativeMethod("vaillant_service_current", { target_address: context.target });
      if (!this._isCurrentVaillantB503Context(context)) return;
      if (env && env.errors && env.errors.length) {
        if (body) body.innerHTML = `<div class="error">${escapeHtml(env.errors[0].message || "error")}</div>`;
        return;
      }
      const payload = env && env.data;
      this._renderB503SlotList(body, payload || { first_active_error: null, slots: [] });
    } catch (err) {
      if (this._isCurrentVaillantB503Context(context) && body) body.innerHTML = `<div class="error">${escapeHtml(String(err))}</div>`;
    }
  }

  async invokeVaillantLiveMonitor(action) {
    const status = this.querySelector('[data-role="vaillant-b503-live-status"]');
    const output = this.querySelector('[data-role="vaillant-b503-live-output"]');
    if (this._targetReselectionRequired) return;
    if (this._vaillantB503CapabilityReason === "PENDING") {
      if (status) status.textContent = "Checking B503 support for the selected target.";
      return;
    }
    const context = this._vaillantB503RequestContext();
    const args = { action: String(action), target_address: context.target };
    const heldToken = this._vaillantB503LiveToken;
    if (action === "disable" && heldToken) {
      const issuer = this._sessionIssuers?.get(heldToken);
      if (!issuer || issuer.invalidation === this._targetListInvalidation) args.issuer_token = heldToken;
    }
    // Explicit disable, like nav-away cleanup, owns only the pair submitted
    // with this request. A same-target enable can replace that pair while the
    // disable response is pending.
    const submittedToken = action === "disable" ? args.issuer_token : null;
    const submittedTarget = action === "disable" ? context.target : null;
	let lifecycleChanged = false;
    try {
      const env = await this._callNativeMethod("vaillant_live_monitor", args);
      if (env && env.errors && env.errors.length) {
        if (status) status.textContent = env.errors[0].message || "error";
        // A rejected explicit disable must remain visible while retaining its
        // issuer token for a later, bounded cleanup attempt.
        if (action === "disable") {
          throw new Error(env.errors[0].message || "disable failed");
        }
		if (this._isVaillantB503LiveMonitorSessionVisible()) await this.refreshVaillantLiveMonitorSession();
        return;
      }
      const payload = env && env.data;
      if (!payload) return;
      if (!this._isCurrentVaillantB503Context(context)) {
        if (action === "disable" && payload.disabled === true &&
          this._vaillantB503LiveToken === submittedToken && this._vaillantB503LiveTarget === submittedTarget) {
          // The request's view can be stale after a target switch, while its
          // submitted pair remains the only held recovery handle. Release that
          // exact pair; never touch a replacement pair.
          this._vaillantB503LiveToken = null;
          this._vaillantB503LiveTarget = null;
        }
        if (action === "enable" && typeof payload.issuer_token === "string" && payload.issuer_token !== "") {
          // A stale enable still needs token-bound cleanup. Retain its pair
          // only when no newer session is held. Otherwise clean up the old
          // pair directly so its response cannot overwrite or clear the
          // current session's recovery handle.
          if (this._vaillantB503LiveToken) {
            await this._disableVaillantB503Pair(payload.issuer_token, context.target);
          } else {
            this._vaillantB503LiveToken = payload.issuer_token;
            this._vaillantB503LiveTarget = context.target;
            await this.handleVaillantB503NavAway(context.target);
          }
        }
        return;
      }
      if (action === "enable" && typeof payload.issuer_token === "string" && payload.issuer_token !== "") {
        this._vaillantB503LiveToken = payload.issuer_token;
        this._vaillantB503LiveTarget = context.target;
		lifecycleChanged = true;
        if (status) status.textContent = "Live-monitor session active.";
      }
      if (action === "read") {
        const hex = typeof payload.raw_hex === "string" ? payload.raw_hex : "";
        if (output) output.textContent = hex;
        if (status) status.textContent = hex ? "OK" : "No frame available yet.";
      }
      if (action === "disable") {
        if (payload.disabled !== true) {
          if (status) status.textContent = "Disable pending: gateway did not confirm session closure.";
          return;
        }
        if (this._vaillantB503LiveToken === submittedToken && this._vaillantB503LiveTarget === submittedTarget) {
          this._vaillantB503LiveToken = null;
          this._vaillantB503LiveTarget = null;
          if (status) status.textContent = "Session disabled.";
        }
		lifecycleChanged = true;
      }
	  if (lifecycleChanged) {
		await this._requalifyVaillantB503CapabilityAfterLifecycle(context, true);
	  } else {
		await this.refreshVaillantLiveMonitorSession();
	  }
    } catch (err) {
      if (status) status.textContent = `Error: ${err}`;
	  if (this._isVaillantB503LiveMonitorSessionVisible()) await this.refreshVaillantLiveMonitorSession();
    }
  }

  _isVaillantB503LiveMonitorSessionVisible() {
	if (!this.isConnected) return false;
	if (this._activeSectionTarget !== "section-vaillant-b503" || this._vaillantB503ActiveTab !== "live-monitor") return false;
	return typeof document === "undefined" || !document.visibilityState || document.visibilityState === "visible";
  }

  _pauseVaillantB503LiveMonitorSessionPolling() {
	this._invalidateVaillantB503SessionStatusRequests();
	if (this._vaillantB503LiveSessionPollTimer) {
	  clearInterval(this._vaillantB503LiveSessionPollTimer);
	  this._vaillantB503LiveSessionPollTimer = undefined;
	}
  }

  _startVaillantB503LiveMonitorSessionPolling() {
	if (!this._vaillantB503LiveSessionVisibilityHandler && typeof document !== "undefined" && typeof document.addEventListener === "function") {
	  this._vaillantB503LiveSessionVisibilityHandler = () => {
		if (this._isVaillantB503LiveMonitorSessionVisible()) {
		  this._startVaillantB503LiveMonitorSessionPolling();
		} else {
		  this._pauseVaillantB503LiveMonitorSessionPolling();
		}
	  };
	  document.addEventListener("visibilitychange", this._vaillantB503LiveSessionVisibilityHandler);
	}
	if (!this._isVaillantB503LiveMonitorSessionVisible() || this._vaillantB503LiveSessionPollTimer) return;
	this._vaillantB503LiveSessionPollTimer = setInterval(() => {
	  if (!this._isVaillantB503LiveMonitorSessionVisible()) {
		this._pauseVaillantB503LiveMonitorSessionPolling();
		return;
	  }
	  void this.refreshVaillantLiveMonitorSession();
	}, vaillantB503LiveSessionPollIntervalMs);
  }

  _stopVaillantB503LiveMonitorSessionPolling() {
	this._pauseVaillantB503LiveMonitorSessionPolling();
	if (this._vaillantB503LiveSessionVisibilityHandler && typeof document !== "undefined" && typeof document.removeEventListener === "function") {
	  document.removeEventListener("visibilitychange", this._vaillantB503LiveSessionVisibilityHandler);
	}
	this._vaillantB503LiveSessionVisibilityHandler = undefined;
  }

  _invalidateVaillantB503SessionStatusRequests() {
	this._vaillantB503SessionStatusRequestVersion = (this._vaillantB503SessionStatusRequestVersion || 0) + 1;
	const active = this._vaillantB503SessionStatusInFlight;
	if (active) active.cancel();
	this._vaillantB503SessionStatusInFlight = undefined;
	this._vaillantB503QueuedSessionStatusRequest = undefined;
  }

  async _requestVaillantB503SessionStatus(target, cleanupToken) {
	const request = { target, version: (this._vaillantB503SessionStatusRequestVersion || 0) + 1 };
	this._vaillantB503SessionStatusRequestVersion = request.version;
	while (this._vaillantB503SessionStatusInFlight) {
	  this._vaillantB503QueuedSessionStatusRequest = request;
	  await this._vaillantB503SessionStatusInFlight.promise;
	  if (this._vaillantB503QueuedSessionStatusRequest !== request) return { current: false };
	  this._vaillantB503QueuedSessionStatusRequest = undefined;
	}
	const controller = typeof AbortController === "function" ? new AbortController() : null;
	let resolveBounded;
	let settled = false;
	const finish = (result) => {
	  if (settled) return;
	  settled = true;
	  clearTimeout(timeout);
	  resolveBounded(result);
	};
	const bounded = new Promise((resolve) => { resolveBounded = resolve; });
	const timeout = setTimeout(() => {
	  if (controller) controller.abort();
	  finish({ error: new Error("B503 session-status request timed out") });
	}, vaillantB503SessionStatusTimeoutMs);
	Promise.resolve(this._callNativeMethod(
	  "vaillant_live_monitor_session",
	  { target_address: request.target },
	  { signal: controller?.signal, readsSession: true, cleanupToken },
	)).then(
	  (env) => finish({ env }),
	  (error) => finish({ error }),
	);
	const inFlight = {
	  request,
	  promise: bounded,
	  cancel: () => {
		if (controller) controller.abort();
		finish({ cancelled: true });
	  },
	};
	this._vaillantB503SessionStatusInFlight = inFlight;
	try {
	  const result = await inFlight.promise;
	  return { ...result, current: !result.cancelled && request.version === this._vaillantB503SessionStatusRequestVersion };
	} finally {
	  if (this._vaillantB503SessionStatusInFlight === inFlight) this._vaillantB503SessionStatusInFlight = undefined;
	}
  }

  _stopVaillantB503DeferredCleanupStatusPolling() {
	if (this._vaillantB503DeferredCleanupStatusPollTimer) {
	  clearInterval(this._vaillantB503DeferredCleanupStatusPollTimer);
	  this._vaillantB503DeferredCleanupStatusPollTimer = undefined;
	}
  }

  _finishVaillantB503DeferredCleanup(deferred) {
	if (this._vaillantB503DeferredCleanup !== deferred) return;
	this._vaillantB503DeferredCleanup = undefined;
	this._stopVaillantB503DeferredCleanupStatusPolling();
  }

  _startVaillantB503DeferredCleanupStatusPolling() {
	if (!this.isConnected || !this._vaillantB503DeferredCleanup || this._vaillantB503DeferredCleanupStatusPollTimer) return;
	this._vaillantB503DeferredCleanupStatusPollTimer = setInterval(() => {
	  void this._refreshVaillantB503DeferredCleanupStatus();
	}, vaillantB503DeferredCleanupStatusPollIntervalMs);
  }

  _recordVaillantB503DeferredCleanupStatusFailure(deferred) {
	if (this._vaillantB503DeferredCleanup !== deferred) return;
	deferred.statusFailures = (deferred.statusFailures || 0) + 1;
	if (deferred.statusFailures >= vaillantB503DeferredCleanupMaxStatusFailures) {
	  // Keep the exact token-target recovery pair.  The bounded read task has
	  // stopped, but an explicit later navigation/action can still clean it up.
	  this._finishVaillantB503DeferredCleanup(deferred);
	}
  }

  _vaillantB503LiveMonitorSessionFromEnvelope(env) {
	if (env?.errors?.length) return null;
	const session = env?.data;
	if (!session || typeof session.state !== "string" || typeof session.owned !== "boolean") return null;
	return session;
  }

  async _refreshVaillantB503DeferredCleanupStatus() {
	if (!this.isConnected) {
	  this._stopVaillantB503DeferredCleanupStatusPolling();
	  return;
	}
	const deferred = this._vaillantB503DeferredCleanup;
	if (!deferred) {
	  this._stopVaillantB503DeferredCleanupStatusPolling();
	  return;
	}
	if (this._vaillantB503LiveToken !== deferred.token || this._vaillantB503LiveTarget !== deferred.target) {
	  this._finishVaillantB503DeferredCleanup(deferred);
	  return;
	}
	try {
	  const result = await this._requestVaillantB503SessionStatus(deferred.target, deferred.token);
	  // The status read can have started before a component disconnect.  Do not
	  // turn that late result into a hidden cleanup write; preserve the pair for
	  // the reconnect path instead.
	  if (!this.isConnected || !result.current) return;
	  if (result.error) {
		this._recordVaillantB503DeferredCleanupStatusFailure(deferred);
		return;
	  }
	  const session = this._vaillantB503LiveMonitorSessionFromEnvelope(result.env);
	  if (!session) {
		this._recordVaillantB503DeferredCleanupStatusFailure(deferred);
		return;
	  }
	  if (this._vaillantB503DeferredCleanup !== deferred ||
		this._vaillantB503LiveToken !== deferred.token || this._vaillantB503LiveTarget !== deferred.target) {
		this._finishVaillantB503DeferredCleanup(deferred);
		return;
	  }
	  this._vaillantB503SessionState = session.state;
	  this._vaillantB503SessionOwned = session.owned;
	  deferred.statusAttempts = (deferred.statusAttempts || 0) + 1;
	  await this._reconcileVaillantB503DeferredCleanup(deferred);
	  if (this._vaillantB503DeferredCleanup === deferred &&
		deferred.statusAttempts >= vaillantB503DeferredCleanupMaxStatusAttempts) {
		// A valid but non-terminal state (for example a refresh that never
		// settles) must not leave an invisible timer running indefinitely.
		this._finishVaillantB503DeferredCleanup(deferred);
	  }
	} catch {
	  this._recordVaillantB503DeferredCleanupStatusFailure(deferred);
	}
  }

  async refreshVaillantLiveMonitorSession() {
    const strip = this.querySelector('[data-role="vaillant-b503-session-strip"]');
    if (this._vaillantB503CapabilityReason === "PENDING" && this._vaillantB503SessionState !== "Refreshing") {
      if (strip) strip.textContent = "Session state: qualification pending.";
      return;
    }
    const context = this._vaillantB503RequestContext();
    try {
	  const result = await this._requestVaillantB503SessionStatus(context.target);
	  if (!result.current || !this._isCurrentVaillantB503Context(context)) return false;
	  if (result.error) {
		if (strip) strip.textContent = "Session state: unavailable.";
		return false;
	  }
	  const session = this._vaillantB503LiveMonitorSessionFromEnvelope(result.env);
	  // A GraphQL error or a null/malformed root is a failed refresh, not an
	  // observed unowned Unknown state.  Retain the last valid state and exact
	  // cleanup pair so this UI result can never release a live server session.
	  if (!session) {
		if (strip) strip.textContent = "Session state: unavailable.";
		return false;
	  }
	  const { state, owned } = session;
	  const previousState = this._vaillantB503SessionState;
	  const previousOwned = this._vaillantB503SessionOwned;
	  this._vaillantB503SessionState = state;
	  this._vaillantB503SessionOwned = owned;
      const ownership = owned ? " Gateway session gate is held." : "";
	  if (strip) strip.innerHTML = `<span data-testid="b503-session-state-label">Session state: ${escapeHtml(state)}.</span>${escapeHtml(ownership)}`;
	  const hadSessionObservation = typeof previousState === "string" && typeof previousOwned === "boolean";
	  const lifecycleChanged = hadSessionObservation && (state !== previousState || owned !== previousOwned);
	  const currentTargetToken = typeof this._vaillantB503LiveToken === "string" && this._vaillantB503LiveToken !== "" &&
		this._vaillantB503LiveTarget === context.target;
	  const observedOwnerlessTerminal = currentTargetToken && !owned && (state === "Idle" || state === "Disabled");
	  if (this._vaillantB503CapabilityReason === "AVAILABLE" && (lifecycleChanged || observedOwnerlessTerminal)) {
		await this._requalifyVaillantB503CapabilityAfterLifecycle(context, false);
		return true;
	  }
	  if (this._vaillantB503CapabilityReason === "UNKNOWN" &&
	    (state !== previousState || owned !== previousOwned)) {
		this.renderVaillantB503Pane("UNKNOWN");
		return true;
	  }
      const operationsBusy = state === "Enabling" || state === "Refreshing";
      for (const role of ["vaillant-b503-live-enable", "vaillant-b503-live-read", "vaillant-b503-live-disable"]) {
        const control = this.querySelector(`[data-role="${role}"]`);
        if (control) control.disabled = operationsBusy;
      }
	  await this._reconcileVaillantB503DeferredCleanup();
	  return true;
    } catch {
      if (this._isCurrentVaillantB503Context(context) && strip) strip.textContent = "Session state: unavailable.";
	  return false;
    }
  }

  async _reconcileVaillantB503DeferredCleanup(candidate) {
	const deferred = candidate || this._vaillantB503DeferredCleanup;
	if (!deferred || deferred.attempted) return;
	if (this._vaillantB503DeferredCleanup !== deferred) return;
	if (this._vaillantB503LiveToken !== deferred.token || this._vaillantB503LiveTarget !== deferred.target) {
	  this._finishVaillantB503DeferredCleanup(deferred);
	  return;
	}
	if (this._vaillantB503SessionState === "Refreshing") return;
	if ((this._vaillantB503SessionState === "Idle" || this._vaillantB503SessionState === "Disabled") && !this._vaillantB503SessionOwned) {
	  if (this._vaillantB503LiveToken === deferred.token && this._vaillantB503LiveTarget === deferred.target) {
		this._vaillantB503LiveToken = null;
		this._vaillantB503LiveTarget = null;
	  }
	  this._finishVaillantB503DeferredCleanup(deferred);
	  return;
	}
	if (this._vaillantB503SessionState !== "Active" || !this._vaillantB503SessionOwned) return;
	deferred.attempted = true;
	await this._disableVaillantB503Pair(deferred.token, deferred.target);
	this._finishVaillantB503DeferredCleanup(deferred);
  }

  async _disableVaillantB503Pair(token, target, status) {
    try {
      const env = await this._callNativeMethod(
        "vaillant_live_monitor",
        { action: "disable", issuer_token: token, target_address: target },
      );
      const message = env?.errors?.[0]?.message;
      const disabled = env?.data?.disabled === true;
      if (message || !disabled) {
        if (status) status.textContent = `Disable pending: ${message || "gateway did not confirm session closure."}`;
        return false;
      }
      // The request owns only the token/target pair it captured before the
      // await. A new enable may have stored a replacement pair while this
      // older cleanup was in flight; its successful confirmation must not
      // erase that newer recoverable cleanup state.
      if (this._vaillantB503LiveToken === token && this._vaillantB503LiveTarget === target) {
        this._vaillantB503LiveToken = null;
        this._vaillantB503LiveTarget = null;
        if (status) status.textContent = "Session disabled.";
      }
	  const context = this._vaillantB503RequestContext();
	  // Nav-away cleanup is detached from a tab swap, so it bypasses the normal
	  // live-monitor action path. Requalify the same current target after either
	  // its immediate or deferred confirmation; this publishes UNKNOWN before the
	  // bounded capability refresh without adding a visible-pane/session request.
	  if (context.target === target) void this._requalifyVaillantB503CapabilityAfterLifecycle(context, false);
      return true;
    } catch (err) {
      if (status) status.textContent = `Disable pending: ${err}`;
      return false;
    }
  }

  async handleVaillantB503NavAway() {
    // Auto-disable on nav-away. Only fires if an issuer token is held,
    // which implies the live-monitor tab entered the Active state. The
    // disable call is best-effort and never blocks navigation. Its token is
    // retained until GraphQL confirms disabled=true so a later bounded cleanup
    // attempt still has the issuer state it needs.
    // Token and target form one recovery pair. Navigation callers may supply
    // the previous picker/card target for their own context bookkeeping, but
    // it is not authority for this cleanup: an earlier failed cleanup can
    // retain a token belonging to a different target (including null/default).
    // Snapshot the held pair together before awaiting its bounded disable.
    const token = this._vaillantB503LiveToken;
    const target = this._vaillantB503LiveTarget;
    const status = this.querySelector('[data-role="vaillant-b503-live-status"]');
    if (!token) return true;
	const active = this._vaillantB503NavAwayCleanupInFlight;
	if (active && active.token === token && active.target === target) return active.promise;
	const cleanup = (async () => {
	  const disabled = await this._disableVaillantB503Pair(token, target, status);
	  if (!disabled) await this._deferVaillantB503RefreshingCleanup(token, target);
	  return disabled;
	})();
	const entry = { token, target, promise: cleanup };
	this._vaillantB503NavAwayCleanupInFlight = entry;
	try {
	  return await cleanup;
	} finally {
	  if (this._vaillantB503NavAwayCleanupInFlight === entry) this._vaillantB503NavAwayCleanupInFlight = undefined;
	}
  }

  async _deferVaillantB503RefreshingCleanup(token, target) {
	// Do not infer lifecycle state from the visible tab's last poll. A
	// SESSION_BUSY disable can race a gateway transition into Refreshing.
	// Errors and malformed/null roots intentionally retain the pair without
	// starting a write-capable task; only a valid authoritative owned lifecycle
	// observation starts bounded read-only recovery. A same-pair Refreshing
	// transition may have settled to Active by the time this serialized read
	// returns, so both states are safe inputs to the captured-token retry.
	const result = await this._requestVaillantB503SessionStatus(target, token);
	if (!result.current || result.error) return;
	const session = this._vaillantB503LiveMonitorSessionFromEnvelope(result.env);
	if (!session || !session.owned || (session.state !== "Refreshing" && session.state !== "Active")) return;
	if (this._vaillantB503LiveToken !== token || this._vaillantB503LiveTarget !== target) return;
	const existing = this._vaillantB503DeferredCleanup;
	if (existing && existing.token === token && existing.target === target) return;
	this._vaillantB503DeferredCleanup = { token, target, attempted: false, statusFailures: 0, statusAttempts: 0 };
	this._startVaillantB503DeferredCleanupStatusPolling();
  }

  async refreshVaillantErrorsHistory() {
    const body = this.querySelector('[data-role="vaillant-b503-history-body"]');
    if (this._vaillantB503CapabilityReason === "PENDING") return;
    const context = this._vaillantB503RequestContext();
    // Epoch fences responses, but a verified history belongs to the resolved
    // target identity. Returning A after B must retain A's last-known rows.
    const cacheKey = context.target === null ? "default" : String(context.target);
    try {
      const env = await this._callNativeMethod("vaillant_errors_history", { target_address: context.target, limit: 5 });
      if (!this._isCurrentVaillantB503Context(context)) return;
      if (env?.errors?.length) {
        const prior = this._vaillantB503HistoryRows(cacheKey);
        this._renderVaillantErrorsHistory(body, prior, { code: "UPSTREAM_RPC_FAILED", message: env.errors[0].message || "History unavailable" });
        return;
      }
      const result = env?.data;
      const rows = Array.isArray(result?.records) ? result.records : [];
      const failure = result?.failure && typeof result.failure === "object" ? result.failure : null;
      const prior = this._vaillantB503HistoryRows(cacheKey);
      const visible = failure && prior.length
        ? Array.from(new Map([...prior, ...rows].map((record) => [record.index, record])).values()).sort((a, b) => Number(a.index) - Number(b.index))
        : rows;
      this._storeVaillantB503HistoryRows(cacheKey, visible);
      this._renderVaillantErrorsHistory(body, visible, failure);
    } catch (error) {
      if (!this._isCurrentVaillantB503Context(context)) return;
      const prior = this._vaillantB503HistoryRows(cacheKey);
      this._renderVaillantErrorsHistory(body, prior, { code: "UPSTREAM_RPC_FAILED", message: "History unavailable" });
    }
  }

  _vaillantB503HistoryRows(cacheKey) {
	const cache = this._targetHistoryCache;
	if (cache instanceof Map) return cache.get(cacheKey) || [];
	// Compatibility with a pre-map in-memory value during a live component
	// upgrade; no epoch-keyed state is retained going forward.
	return cache?.key === cacheKey && Array.isArray(cache.rows) ? cache.rows : [];
  }

  _storeVaillantB503HistoryRows(cacheKey, rows) {
	if (!(this._targetHistoryCache instanceof Map)) this._targetHistoryCache = new Map();
	this._targetHistoryCache.set(cacheKey, rows);
  }

  _renderVaillantErrorsHistory(body, rows, failure) {
    if (!body) return;
    const table = rows.length
      ? `<table class="table"><thead><tr><th>Index</th><th>First active error</th><th>Slots</th></tr></thead><tbody>${rows.map((record) => `<tr><td>${escapeHtml(record.index)}</td><td>${escapeHtml(record.first_active_error ?? "—")}</td><td>${escapeHtml((record.slots || []).map((slot) => slot ?? "—").join(", "))}</td></tr>`).join("")}</tbody></table>`
      : "<div class=\"muted-inline\">No history records.</div>";
    const warning = failure
      ? `<div class="error" data-testid="b503-history-partial">History stopped at index ${escapeHtml(failure.index ?? "unknown")}: ${escapeHtml(failure.code || "UPSTREAM_RPC_FAILED")} — ${escapeHtml(failure.message || "unavailable")}</div>`
      : "";
    body.innerHTML = `${table}${warning}`;
  }
}

customElements.define("portal-shell", PortalShell);
