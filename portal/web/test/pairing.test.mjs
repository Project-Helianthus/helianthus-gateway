import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import vm from "node:vm";
import test from "node:test";

// The fixture driver declares the pairing operations on one node, next to other
// reads of its own. `browse` is its topology read. A second hosted driver
// declares nothing that the pairing page may call.
const pairingNode = "/installations/a/instances/fixture/c";
const otherNode = "/installations/a/instances/other/d";
const pairingLocals = [
  "browse", "open_pairing_window", "close_pairing_window", "select", "connect", "connect_with_pin", "confirm", "cancel",
  "retry_trusted", "untrust", "status", "partners", "sessions_list", "topology_get", "features_data_set",
];
const memberKey = (namespace, instance, node, local) => ({ namespace, instance, node: node.slice(1), local });
const pairingMethods = () => [
  ...["alpha", "status"].map((local) => ({ withdrawn: false, key: memberKey("other", "d", otherNode, local) })),
  ...pairingLocals.map((local) => ({ withdrawn: false, key: memberKey("fixture", "c", pairingNode, local) })),
];

// Serves /graphql the way the gateway does: two tree reads list the declared
// methods, and the call field of the namespace runs one of them. `answer`
// receives the decoded call and returns { state_revision, data, error }.
function pairingEndpoint(answer, methods) {
  const requests = [];
  const ok = (payload) => ({ ok: true, status: 200, json: async () => payload });
  const fetchImpl = async (url, init) => {
    const { query, variables } = JSON.parse(init.body);
    requests.push({ url: String(url), init, query, variables });
    if (query.startsWith("query NativeInstances")) {
      return ok({ data: { tree_list: { entries: [otherNode, pairingNode].map((ref) => ({ node: { descriptor: { ref } } })) } } });
    }
    if (query.startsWith("query NativeMethods")) {
      const page = (ref) => ({ entries: methods.filter(({ key }) => `/${key.node}` === ref).map((descriptor) => ({ method: { descriptor } })) });
      return ok({ data: Object.fromEntries(Object.entries(variables).map(([name, ref]) => [name, page(ref)])) });
    }
    assert.equal(query, "mutation NativeCall($key: member_key_input!, $input: String) { fixture_call(key: $key, input: $input) { native error } }");
    const { local } = variables.key;
    assert.deepEqual(variables.key, memberKey("fixture", "c", pairingNode, local));
    const operation = local === "browse" ? "topology" : local;
    const { state_revision, data, error = null } = await answer(operation, JSON.parse(Buffer.from(variables.input, "base64").toString("utf8")));
    const read = ["status", "partners", "topology"].includes(operation);
    const native = read ? { contract: "fixture.v1", request_id: "", state_revision, data, error } : { state_revision, ...data };
    return ok({ data: { fixture_call: { native: Buffer.from(JSON.stringify(native)).toString("base64"), error: error?.code ?? null } } });
  };
  return { requests, fetchImpl };
}

const issue817UUID = "81700000-0000-4000-8000-000000000001";

async function issue817Shell(answer, elements = new Map(), methods = pairingMethods()) {
  const { requests, fetchImpl } = pairingEndpoint(answer, methods);
  const here = path.dirname(fileURLToPath(import.meta.url));
  const sourcePath = path.resolve(here, "../src/app.js");
  const source = await readFile(sourcePath, "utf8");
  class FakeHTMLElement {}
  const storageWrites = [];
  const documentListeners = new Map();
  const timers = new Map();
  let uuidSequence = 0;
  const sandbox = {
    console: { error() {}, warn() {}, log() {} },
    document: {
      documentElement: { setAttribute() {} },
      visibilityState: "visible",
      addEventListener(name, handler) { documentListeners.set(name, handler); },
      removeEventListener(name, handler) {
        if (documentListeners.get(name) === handler) documentListeners.delete(name);
      },
    },
    customElements: { define() {} },
    HTMLElement: FakeHTMLElement,
    localStorage: {
      getItem: () => null,
      setItem: (key, value) => storageWrites.push([key, value]),
    },
    fetch: fetchImpl,
    crypto: { randomUUID: () => `81700000-0000-4000-8000-${String(++uuidSequence).padStart(12, "0")}` },
    AbortController,
    URLSearchParams,
    TextDecoder,
    TextEncoder,
    atob,
    btoa,
    setInterval: () => 1,
    clearInterval() {},
    setTimeout: (callback, delay) => {
      const timer = { callback, delay, cleared: false };
      timers.set(timer, timer);
      return timer;
    },
    clearTimeout: (timer) => { if (timer) timer.cleared = true; },
  };
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(`${source}\n;globalThis.__PortalShell = PortalShell;`, sandbox, { filename: pathToFileURL(sourcePath).href });
  const shell = new sandbox.__PortalShell();
  shell.querySelector = (selector) => elements.get(selector) || null;
  shell.querySelectorAll = () => [];
  shell._graphqlEndpoint = "/graphql";
  return { shell, requests, storageWrites, documentListeners, document: sandbox.document, timers, source };
}

function topologyTree() {
  let html = "";
  const tree = {
    get innerHTML() { return html; },
    set innerHTML(value) { html = value; },
    querySelectorAll(selector) {
      assert.equal(selector, '[data-pairing-topology-action="continue"]');
      const controls = [];
      const pattern = /<button class="button" data-pairing-topology-action="continue" data-pairing-node="([^"]*)" data-pairing-cursor="([^"]*)">More<\/button>/g;
      for (const match of html.matchAll(pattern)) {
        const markup = match[0];
        controls.push({
          getAttribute(name) {
            if (name === "data-pairing-node") return match[1];
            if (name === "data-pairing-cursor") return match[2];
            return null;
          },
          remove() { html = html.replace(markup, ""); },
        });
      }
      return controls;
    },
  };
  return tree;
}

test("Portal source contains no pairing login, credential, session, or CSRF surface", async () => {
  const { source } = await issue817Shell(async () => ({ state_revision: 1, data: {} }));
  for (const forbidden of [
    "loginPairingAdmin",
    "_pairingCSRFToken",
    "X-CSRF-Token",
    "pairing-owner-username",
    "pairing-owner-password",
    "pairing-login",
    "Owner username",
    "Owner credential",
    ">Authenticate<",
    "owner session is not authenticated",
  ]) {
    assert.equal(source.includes(forbidden), false, `Portal retains auth token ${forbidden}`);
  }
  assert.equal(source.includes("/admin/"), false, "Portal retains an administration route");
  assert.match(source, /data-role="pairing-window-open"/);
  assert.match(source, /data-role="pairing-candidate-confirm"/);
  assert.match(source, /data-role="pairing-topology-tree"/);
});

test("Portal status and all four partner views read native methods without auth headers", async () => {
  const calls = [];
  const status = { textContent: "" };
  const partners = { innerHTML: "", addEventListener() {} };
  const candidate = { textContent: "" };
  const { shell, requests } = await issue817Shell(async (operation, args) => {
    calls.push({ operation, args });
    if (operation === "status") return { state_revision: 7, data: { status: "ready" } };
    const { view } = args;
    const row = view === "candidate" ? { view, remote_ski: "a".repeat(40), candidate_state: "tls_bound" } : { view };
    return { state_revision: 7, data: { partners: [row] } };
  }, new Map([
    ['[data-role="pairing-status"]', status],
    ['[data-role="pairing-pair-partners"]', partners],
    ['[data-role="pairing-candidate"]', candidate],
  ]));

  await shell.refreshPairingStatus();
  for (const view of ["trusted", "connected", "discovered", "candidate"]) await shell.refreshPairingPartners(view);
  assert.equal(shell._pairingStateRevision, 7);
  assert.equal(shell._pairingCandidate.remote_ski, "a".repeat(40));
  assert.deepEqual(calls, [
    { operation: "status", args: {} },
    ...["trusted", "connected", "discovered", "candidate"].map((view) => ({ operation: "partners", args: { view } })),
  ]);
  for (const request of requests) {
    assert.equal(request.url, "/graphql");
    assert.deepEqual(Object.keys(request.init.headers).sort(), ["accept", "content-type"]);
  }
});

test("Portal emits the exact closed mutation matrix with revision and idempotency key only", async (t) => {
  const cases = [
    { name: "open", invoke: (shell) => shell.openPairingWindow(), operation: "open_pairing_window", args: { duration_ns: 300_000_000_000 } },
    { name: "close", invoke: (shell) => shell.closePairingWindow(), operation: "close_pairing_window", args: {} },
    { name: "select", invoke: (shell) => shell.selectPairingObservation("observation-1"), operation: "select", args: { observation_id: "observation-1", ski: "c".repeat(40) } },
    { name: "cancel", setup: (shell) => { shell._pairingCandidate = { remote_ski: "a".repeat(40) }; }, invoke: (shell) => shell.cancelPairingCandidate(), operation: "cancel", args: { ski: "a".repeat(40) } },
    { name: "retry", invoke: (shell) => shell.retryPairingPartner("partner-1"), operation: "retry_trusted", args: { partner_id: "partner-1" } },
    { name: "untrust", setup: (shell) => { shell._pairingUntrustArmedID = "partner-2"; }, invoke: (shell) => shell.untrustPairingPartner("partner-2"), operation: "untrust", args: { partner_id: "partner-2" } },
    { name: "connect", setup: (shell) => { shell._pairingSelection = { id: "selection-1" }; }, invoke: (shell) => shell.connectPairingSelection(), operation: "connect", args: { selection_id: "selection-1" } },
    { name: "confirm", setup: (shell) => { shell._pairingCandidate = { remote_ski: "b".repeat(40) }; }, invoke: (shell) => shell.confirmPairingCandidate("b".repeat(40)), operation: "confirm", args: { ski: "b".repeat(40) } },
  ];

  for (const entry of cases) {
    await t.test(entry.name, async () => {
      const calls = [];
      const { shell } = await issue817Shell(async (operation, args) => {
        calls.push({ operation, args });
        return { state_revision: 10, data: { outcome: entry.name, action_id: "action-817", selection_id: "selection-817" } };
      }, new Map([['[data-role="pairing-select-ski"]', { value: "c".repeat(40) }]]));
      shell._pairingStateRevision = 9;
      entry.setup?.(shell);
      await entry.invoke(shell);
      assert.deepEqual(calls, [{
        operation: entry.operation,
        args: { ...entry.args, expected_state_revision: 9, idempotency_key: issue817UUID },
      }]);
      assert.equal(shell._pairingStateRevision, 10);
    });
  }
});

test("selection requires independently entered complete OOB SKI and connect keeps only selection_id", async () => {
  const calls = [];
  const partners = { innerHTML: "" };
  const selectSKI = { value: "c".repeat(40) };
  const { shell } = await issue817Shell(async (operation, args) => {
    calls.push({ operation, args });
    if (operation === "select") return { state_revision: 8, data: { outcome: "selected", selection_id: "selection-1" } };
    return { state_revision: 9, data: { outcome: "connecting", action_id: "action-1" } };
  }, new Map([
    ['[data-role="pairing-pair-partners"]', partners],
    ['[data-role="pairing-select-ski"]', selectSKI],
  ]));
  shell._pairingStateRevision = 7;
  shell.renderPairingPartners([{ observation_id: "observation-1", remote_ski: "d".repeat(40), endpoint: "192.0.2.10:4712", view: "discovered" }], "discovered");
  assert.doesNotMatch(partners.innerHTML, /data-pairing-ski=/);

  await shell.selectPairingObservation("observation-1");
  assert.deepEqual(calls[0].args, { observation_id: "observation-1", ski: "c".repeat(40), expected_state_revision: 7, idempotency_key: issue817UUID });
  assert.equal(selectSKI.value, "");
  await shell.connectPairingSelection();
  assert.equal(calls[1].operation, "connect");
  assert.deepEqual(Object.keys(calls[1].args).sort(), ["expected_state_revision", "idempotency_key", "selection_id"]);
  assert.equal(calls[1].args.selection_id, "selection-1");
  assert.equal(calls[1].args.expected_state_revision, 8);
});

test("PIN connect never enters generic pending replay and clears the password field immediately", async () => {
  const calls = [];
  const pin = { value: "A1b2C3d4" };
  const status = { textContent: "" };
  const { shell, storageWrites } = await issue817Shell(async (operation, args) => {
    calls.push({ operation, args });
    return { state_revision: 11, data: { action_id: "action-848", outcome: "connection_started" } };
  }, new Map([
    ['[data-role="pairing-connect-pin"]', pin],
    ['[data-role="pairing-pair-status"]', status],
  ]));
  shell._pairingStateRevision = 10;
  shell._pairingSelection = { id: "selection-848" };
  shell._pairingPINRequested = true;
  await shell.connectPairingSelection();
  assert.equal(pin.value, "");
  assert.equal(shell._pairingPendingMutation, undefined);
  assert.equal(shell._pairingActiveActionID, "action-848");
  assert.equal(storageWrites.length, 0);
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0], {
    operation: "connect_with_pin",
    args: { selection_id: "selection-848", pin: "A1b2C3d4", expected_state_revision: 10, idempotency_key: issue817UUID },
  });
  assert.doesNotMatch(shell._pairingPendingMutation ? JSON.stringify(shell._pairingPendingMutation) : "", /A1b2C3d4/);
});

test("Portal renders only the six documented terminal PIN outcomes", async () => {
  const status = { textContent: "" };
  const { shell } = await issue817Shell(async () => ({ state_revision: 1, data: {} }), new Map([
    ['[data-role="pairing-pair-status"]', status],
  ]));
  shell._pairingActiveActionID = "action-848";
  for (const outcome of ["pin_required", "pin_optional", "pin_busy", "pin_rejected", "pin_unavailable", "pin_protocol_error"]) {
    shell._pairingActiveActionID = "action-848";
    shell.renderPairingActiveAction({ action_id: "action-848", state: "terminal", outcome, expiry: new Date(Date.now() + 60_000).toISOString() });
    assert.notEqual(status.textContent, "");
  }
  assert.equal((await readFile(path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../src/app.js"), "utf8")).includes("localStorage.setItem(\"pairing"), false);
});

test("network retry reuses the exact operation, arguments and idempotency key", async () => {
  const calls = [];
  let first = true;
  const { shell } = await issue817Shell(async (operation, args) => {
    calls.push({ operation, args });
    if (first) {
      first = false;
      throw new Error("connection reset after send");
    }
    return { state_revision: 10, data: { outcome: "pairing_window_opened", replayed: true } };
  });
  shell._pairingStateRevision = 9;
  await assert.rejects(shell.openPairingWindow(), /connection reset/);
  await shell.retryPendingPairingMutation();
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[0], calls[1]);
  assert.equal(calls[0].args.idempotency_key, issue817UUID);
});

test("candidate and raw topology remain active-memory only and clear on visibility loss", async () => {
  const candidate = { textContent: "" };
  const input = { value: "a".repeat(40) };
  const tree = { innerHTML: "", addEventListener() {} };
  const { shell, storageWrites, documentListeners, document } = await issue817Shell(async (operation, args) => {
    if (operation === "topology") {
      return { state_revision: 12, data: { snapshot_id: "snapshot-1", snapshot_hash: `sha256:${"c".repeat(64)}`, parent_node_id: null, nodes: [{ node_id: "node-1", parent_node_id: null, kind: "device", sort_key: "device|1", payload: { type: "EnergyManagementSystem" } }] } };
    }
    return { state_revision: 12, data: { partners: [{ view: "candidate", remote_ski: "a".repeat(40), candidate_state: "tls_bound" }] } };
  }, new Map([
    ['[data-role="pairing-candidate"]', candidate],
    ['[data-role="pairing-confirm-ski"]', input],
    ['[data-role="pairing-topology-tree"]', tree],
  ]));

  shell.bindPairingEvents();
  await shell.refreshPairingPartners("candidate");
  assert.equal(shell._pairingCandidate.remote_ski, "a".repeat(40));
  input.value = "a".repeat(40);
  assert.equal(storageWrites.length, 0);
  await shell.loadPairingTopologyRoot("partner-1");
  assert.equal(storageWrites.length, 0);
  assert.equal(shell._pairingCandidate.remote_ski, "a".repeat(40), "an unrelated topology response cleared the active candidate");
  assert.equal(input.value, "a".repeat(40), "an unrelated topology response cleared the independent candidate comparison");
  assert.match(tree.innerHTML, /EnergyManagementSystem/);
  document.visibilityState = "hidden";
  documentListeners.get("visibilitychange")();
  assert.equal(shell._pairingCandidate, undefined);
  assert.equal(candidate.textContent, "");
  assert.equal(input.value, "");
  assert.doesNotMatch(tree.innerHTML, /EnergyManagementSystem/);
});

test("newest candidate survives delayed unrelated admin responses and older candidate refreshes", async (t) => {
  const candidateOne = {
    view: "candidate",
    remote_ski: "a".repeat(40),
    remote_id: "remote-one",
    candidate_state: "tls_bound",
    candidate_expires_at: new Date(Date.now() + 60_000).toISOString(),
  };
  const candidateTwo = {
    view: "candidate",
    remote_ski: "b".repeat(40),
    remote_id: "remote-two",
    candidate_state: "tls_bound",
    candidate_expires_at: new Date(Date.now() + 120_000).toISOString(),
  };
  const unrelatedCases = {
    status: (shell) => shell.refreshPairingStatus(),
    partners: (shell) => shell.refreshPairingPartners("trusted"),
    discovery: (shell) => shell.refreshPairingPartners("discovered"),
    selection: (shell) => shell.selectPairingObservation("observation-delayed"),
    readiness: (shell) => shell.pairingCall("status"),
  };

  for (const [name, startUnrelated] of Object.entries(unrelatedCases)) {
    await t.test(`delayed ${name}`, async () => {
      const delayed = issue848Deferred();
      const candidate = { textContent: "" };
      const confirmSKI = { value: "c".repeat(40) };
      const selectSKI = { value: "d".repeat(40) };
      let candidateCall = 0;
      const { shell } = await issue817Shell(async (operation, args) => {
        if (args.view === "candidate") {
          candidateCall += 1;
          const row = candidateCall === 1 ? candidateOne : candidateTwo;
          return { state_revision: 20 + candidateCall, data: { partners: [row] } };
        }
        return delayed.promise;
      }, new Map([
        ['[data-role="pairing-candidate"]', candidate],
        ['[data-role="pairing-confirm-ski"]', confirmSKI],
        ['[data-role="pairing-select-ski"]', selectSKI],
        ['[data-role="pairing-status"]', { textContent: "" }],
        ['[data-role="pairing-pair-partners"]', { innerHTML: "", addEventListener() {} }],
        ['[data-role="pairing-links-partners"]', { innerHTML: "", addEventListener() {} }],
        ['[data-role="pairing-selection-controls"]', { innerHTML: "" }],
      ]));
      shell._pairingWorkspace = "pair";
      shell._pairingStateRevision = 20;

      const pending = startUnrelated(shell);
      await shell.refreshPairingPartners("candidate");
      await shell.refreshPairingPartners("candidate");
      confirmSKI.value = candidateTwo.remote_ski;
      const candidateTimer = shell._pairingCandidateTimer;

      delayed.resolve(name === "selection"
        ? { state_revision: 23, data: { outcome: "selected", selection_id: "selection-delayed" } }
        : { state_revision: 23, data: { partners: [], readiness: { process_readiness: "ready" } } });
      await pending;

      assert.deepEqual(JSON.parse(JSON.stringify(shell._pairingCandidate)), candidateTwo);
      assert.equal(confirmSKI.value, candidateTwo.remote_ski);
      assert.equal(shell._pairingCandidateTimer, candidateTimer);
    });
  }

  await t.test("older candidate response", async () => {
    const delayedFirst = issue848Deferred();
    const candidate = { textContent: "" };
    const confirmSKI = { value: "" };
    let candidateCall = 0;
    const { shell } = await issue817Shell(async () => {
      candidateCall += 1;
      if (candidateCall === 1) {
        return delayedFirst.promise;
      }
      return { state_revision: 32, data: { partners: [candidateTwo] } };
    }, new Map([
      ['[data-role="pairing-candidate"]', candidate],
      ['[data-role="pairing-confirm-ski"]', confirmSKI],
      ['[data-role="pairing-pair-partners"]', { innerHTML: "", addEventListener() {} }],
    ]));

    const first = shell.refreshPairingPartners("candidate");
    await shell.refreshPairingPartners("candidate");
    confirmSKI.value = candidateTwo.remote_ski;
    const candidateTimer = shell._pairingCandidateTimer;
    delayedFirst.resolve({ state_revision: 31, data: { partners: [candidateOne] } });
    await first;

    assert.deepEqual(JSON.parse(JSON.stringify(shell._pairingCandidate)), candidateTwo);
    assert.equal(confirmSKI.value, candidateTwo.remote_ski);
    assert.equal(shell._pairingCandidateTimer, candidateTimer);
  });
});

test("Pairing renders three separate pair, links and topology workspaces", async () => {
  const { source } = await issue817Shell(async () => ({ state_revision: 1, data: {} }));
  assert.match(source, /data-role="pairing-workspace-nav"/);
  for (const workspace of ["pair", "links", "topology"]) {
    assert.match(source, new RegExp(`data-pairing-workspace="${workspace}"`));
    assert.match(source, new RegExp(`data-pairing-workspace-target="${workspace}"`));
  }
  const topologyPanel = source.match(/data-pairing-workspace="topology"[\s\S]*?<\/section>/)?.[0] || "";
  for (const forbidden of ["pairing-window-open", "pairing-candidate-confirm", "data-pairing-action=\\\"retry\\\"", "data-pairing-action=\\\"untrust\\\""]) {
    assert.equal(topologyPanel.includes(forbidden), false, `topology retains mutation control ${forbidden}`);
  }
});

test("trusted offline rows show reconnect required and never expose Open topology", async () => {
  const linkPartners = { innerHTML: "" };
  const { shell } = await issue817Shell(async () => ({ state_revision: 4, data: {} }), new Map([
    ['[data-role="pairing-links-partners"]', linkPartners],
  ]));
  shell.renderPairingPartners([{ partner_id: "trusted-1", view: "trusted", trust_state: "trusted" }], "trusted");
  assert.match(linkPartners.innerHTML, /Reconnect required/);
  assert.match(linkPartners.innerHTML, /data-pairing-action="retry"/);
  assert.doesNotMatch(linkPartners.innerHTML, /data-pairing-action="topology"/);
});

test("topology peer refresh requests only the connected view and Open topology only reads", async () => {
  const calls = [];
  const topologyPeers = { innerHTML: "" };
  const tree = { innerHTML: "" };
  const { shell } = await issue817Shell(async (operation, args) => {
    calls.push({ operation, args });
    if (operation === "partners") {
      return { state_revision: 5, data: { partners: [{ partner_id: "live-1", view: "connected", connection_state: "connected" }] } };
    }
    return { state_revision: 5, data: { snapshot_id: "snapshot-1", snapshot_hash: `sha256:${"a".repeat(64)}`, parent_node_id: null, nodes: [] } };
  }, new Map([
    ['[data-role="pairing-topology-peers"]', topologyPeers],
    ['[data-role="pairing-topology-tree"]', tree],
  ]));

  await shell.refreshPairingTopologyPeers();
  assert.match(topologyPeers.innerHTML, /data-pairing-action="topology"/);
  await shell.loadPairingTopologyRoot("live-1");
  assert.deepEqual(calls, [
    { operation: "partners", args: { view: "connected" } },
    { operation: "topology", args: { partner_id: "live-1", request: "root" } },
  ]);
});

test("Portal root topology continuation omits parent_node_id", async () => {
  const calls = [];
  const tree = { innerHTML: "" };
  const { shell } = await issue817Shell(async (operation, args) => {
    calls.push({ operation, args });
    return { state_revision: 5, data: { snapshot_id: "snapshot-1", snapshot_hash: `sha256:${"a".repeat(64)}`, parent_node_id: null, nodes: [{ node_id: "root-9", parent_node_id: null, kind: "device", payload: { type: "Device" } }] } };
  }, new Map([
    ['[data-role="pairing-topology-tree"]', tree],
  ]));
  shell._pairingTopologyPartnerID = "live-1";
  shell._pairingTopologySnapshotID = "snapshot-1";

  await shell.loadPairingTopologyChildren("", "root-cursor");

  assert.deepEqual(calls, [
    { operation: "topology", args: { partner_id: "live-1", request: "continue", snapshot_id: "snapshot-1", cursor: "root-cursor" } },
  ]);
  assert.match(tree.innerHTML, /root-9/);
  await assert.rejects(shell.loadPairingTopologyChildren("", ""), /topology snapshot expired/);
});

test("Portal removes only the consumed continuation across three root and child pages", async (t) => {
  for (const entry of [
    { name: "root", parentNodeID: "" },
    { name: "child", parentNodeID: "feature-1" },
  ]) {
    await t.test(entry.name, async () => {
      const calls = [];
      const tree = topologyTree();
      const pages = [
        { snapshot_id: "snapshot-1", parent_node_id: entry.parentNodeID || null, nodes: [{ node_id: `${entry.name}-2`, kind: "feature" }], next_cursor: `${entry.name}-cursor-2` },
        { snapshot_id: "snapshot-1", parent_node_id: entry.parentNodeID || null, nodes: [{ node_id: `${entry.name}-3`, kind: "feature" }] },
      ];
      const { shell } = await issue817Shell(async (operation, args) => {
        calls.push({ operation, args });
        return { state_revision: 5, data: pages.shift() };
      }, new Map([
        ['[data-role="pairing-topology-tree"]', tree],
      ]));
      shell._pairingTopologyPartnerID = "live-1";
      shell._pairingTopologySnapshotID = "snapshot-1";
      shell.renderPairingTopologyPage({
        snapshot_id: "snapshot-1",
        parent_node_id: entry.parentNodeID || null,
        nodes: [{ node_id: `${entry.name}-1`, kind: "feature" }],
        next_cursor: `${entry.name}-cursor-1`,
      }, false);

      await shell.loadPairingTopologyChildren(entry.parentNodeID, `${entry.name}-cursor-1`);
      assert.doesNotMatch(tree.innerHTML, new RegExp(`data-pairing-cursor="${entry.name}-cursor-1"`));
      assert.match(tree.innerHTML, new RegExp(`data-pairing-cursor="${entry.name}-cursor-2"`));

      await shell.loadPairingTopologyChildren(entry.parentNodeID, `${entry.name}-cursor-2`);
      assert.doesNotMatch(tree.innerHTML, /data-pairing-topology-action="continue"/);
      assert.match(tree.innerHTML, new RegExp(`${entry.name}-1`));
      assert.match(tree.innerHTML, new RegExp(`${entry.name}-2`));
      assert.match(tree.innerHTML, new RegExp(`${entry.name}-3`));
      assert.deepEqual(calls, [2, 3].map((page) => ({
        operation: "topology",
        args: {
          partner_id: "live-1", request: "continue", snapshot_id: "snapshot-1",
          ...(entry.parentNodeID ? { parent_node_id: entry.parentNodeID } : {}), cursor: `${entry.name}-cursor-${page - 1}`,
        },
      })));
    });
  }
});

test("workspace navigation clears only the departing workspace volatile authority", async () => {
  const panels = ["pair", "links", "topology"].map((name) => ({ dataset: { pairingWorkspace: name }, hidden: false }));
  const buttons = ["pair", "links", "topology"].map((name) => ({ dataset: { pairingWorkspaceTarget: name }, setAttribute() {} }));
  const { shell } = await issue817Shell(async () => ({ state_revision: 1, data: {} }));
  shell.querySelectorAll = (selector) => selector.includes("workspace-target") ? buttons : panels;
  shell.clearPairingCandidate = () => { shell._candidateCleared = true; };
  shell.clearPairingTopologyTree = () => { shell._topologyCleared = true; };
  shell._pairingWorkspace = "pair";
  shell._pairingSelection = { id: "selection-1" };
  shell._pairingUntrustArmedID = "partner-1";
  shell.switchPairingWorkspace("links");
  assert.equal(shell._candidateCleared, true);
  assert.equal(shell._pairingSelection, undefined);
  shell.switchPairingWorkspace("topology");
  assert.equal(shell._pairingUntrustArmedID, undefined);
  shell.switchPairingWorkspace("pair");
  assert.equal(shell._topologyCleared, true);
});

function issue848PairingElements() {
  const elements = new Map([
    ['[data-role="pairing-connect-pin"]', { value: "A1b2C3d4" }],
    ['[data-role="pairing-select-ski"]', { value: "a".repeat(40) }],
    ['[data-role="pairing-confirm-ski"]', { value: "b".repeat(40) }],
    ['[data-role="pairing-candidate"]', { textContent: "candidate-secret" }],
    ['[data-role="pairing-retry-pending"]', { disabled: false }],
    ['[data-role="pairing-pair-status"]', { textContent: "pairing" }],
    ['[data-role="pairing-selection-controls"]', { innerHTML: '<button data-pairing-action="connect">stale</button><input data-role="pairing-connect-pin" value="A1b2C3d4">' }],
  ]);
  for (const element of elements.values()) element.addEventListener = () => {};
  return elements;
}

function primeIssue848PairingAuthority(shell) {
  shell._pairingWorkspace = "pair";
  shell._pairingCandidate = { remote_ski: "b".repeat(40), candidate_state: "tls_bound" };
  shell._pairingCandidateTimer = { cleared: false };
  shell._pairingSelection = { id: "selection-secret" };
  shell._pairingPINRequested = true;
  shell._pairingPendingMutation = { operation: "confirm", args: "request-secret", idempotencyKey: "pending-secret", workspace: "pair" };
  shell._pairingPendingMutationTimer = { cleared: false };
  shell._pairingActiveActionID = "action-secret";
  shell._pairingLastActiveAction = { action_id: "action-secret", state: "running" };
  shell._pairingActiveActionTimer = { cleared: false };
  shell._pairingActiveActionRetries = 1;
  shell._pairingUntrustArmedID = "partner-secret";
}

function assertIssue848PairingAuthorityCleared(shell, elements) {
  for (const role of ["pairing-connect-pin", "pairing-select-ski", "pairing-confirm-ski"]) {
    assert.equal(elements.get(`[data-role="${role}"]`).value, "", `${role} was retained`);
  }
  assert.equal(elements.get('[data-role="pairing-candidate"]').textContent, "");
  assert.equal(elements.get('[data-role="pairing-retry-pending"]').disabled, true);
  assert.equal(elements.get('[data-role="pairing-selection-controls"]').innerHTML, "");
  assert.equal(shell._pairingCandidate, undefined);
  assert.equal(shell._pairingCandidateTimer, undefined);
  assert.equal(shell._pairingSelection, undefined);
  assert.equal(shell._pairingPINRequested, false);
  assert.equal(shell._pairingPendingMutation, undefined);
  assert.equal(shell._pairingPendingMutationTimer, undefined);
  assert.equal(shell._pairingActiveActionID, undefined);
  assert.equal(shell._pairingLastActiveAction, undefined);
  assert.equal(shell._pairingActiveActionTimer, undefined);
  assert.equal(shell._pairingActiveActionRetries, 0);
}

test("leaving the pair workspace clears every transient pairing authority", async (t) => {
  for (const destination of ["links", "topology"]) {
    await t.test(destination, async () => {
      const elements = issue848PairingElements();
      const { shell } = await issue817Shell(async () => ({ state_revision: 1, data: {} }), elements);
      shell.querySelectorAll = () => [];
      primeIssue848PairingAuthority(shell);
      shell.switchPairingWorkspace(destination);
      assertIssue848PairingAuthorityCleared(shell, elements);
    });
  }
});

test("visibility loss, component disconnect, and leaving Pairing clear pairing authority", async (t) => {
  await t.test("visibility loss", async () => {
    const elements = issue848PairingElements();
    const { shell, document, documentListeners } = await issue817Shell(async () => ({ state_revision: 1, data: {} }), elements);
    shell.bindPairingEvents();
    primeIssue848PairingAuthority(shell);
    document.visibilityState = "hidden";
    documentListeners.get("visibilitychange")();
    assertIssue848PairingAuthorityCleared(shell, elements);
  });

  await t.test("component disconnect", async () => {
    const elements = issue848PairingElements();
    const { shell } = await issue817Shell(async () => ({ state_revision: 1, data: {} }), elements);
    shell.endBootstrapLifecycle = () => {};
    primeIssue848PairingAuthority(shell);
    shell.disconnectedCallback();
    assertIssue848PairingAuthorityCleared(shell, elements);
  });

  await t.test("leave Pairing section", async () => {
    const elements = issue848PairingElements();
    const { shell } = await issue817Shell(async () => ({ state_revision: 1, data: {} }), elements);
    shell.querySelectorAll = () => [];
    shell._activeSectionTarget = "section-pairing";
    primeIssue848PairingAuthority(shell);
    shell.activateSection("section-registry");
    assertIssue848PairingAuthorityCleared(shell, elements);
  });
});

test("candidate, pending replay, and active action expiry retire their volatile caches", async () => {
  const elements = issue848PairingElements();
  let fetchMode = "candidate";
  const { shell } = await issue817Shell(async () => {
    if (fetchMode === "candidate") {
      return { state_revision: 12, data: { partners: [{ view: "candidate", remote_ski: "b".repeat(40), candidate_state: "tls_bound", candidate_expires_at: new Date(Date.now() + 1000).toISOString() }] } };
    }
    throw new Error("ambiguous network failure");
  }, elements);
  await shell.refreshPairingPartners("candidate");
  assert.ok(shell._pairingCandidateTimer);
  shell._pairingCandidateTimer.callback();
  assert.equal(shell._pairingCandidate, undefined);
  assert.equal(elements.get('[data-role="pairing-confirm-ski"]').value, "");

  fetchMode = "pending";
  shell._pairingStateRevision = 12;
  await assert.rejects(shell.openPairingWindow(), /ambiguous network failure/);
  assert.ok(shell._pairingPendingMutationTimer);
  shell._pairingPendingMutationTimer.callback();
  assert.equal(shell._pairingPendingMutation, undefined);
  assert.equal(shell._pairingPendingMutationTimer, undefined);
  assert.equal(elements.get('[data-role="pairing-retry-pending"]').disabled, true);

  shell._pairingActiveActionID = "action-expired";
  shell._pairingLastActiveAction = { action_id: "action-expired", state: "running" };
  shell._pairingActiveActionTimer = { cleared: false };
  shell._pairingActiveActionRetries = 1;
  shell.renderPairingActiveAction({ action_id: "action-expired", state: "running", expiry: new Date(Date.now() - 1).toISOString() });
  assert.equal(shell._pairingActiveActionID, undefined);
  assert.equal(shell._pairingLastActiveAction, undefined);
  assert.equal(shell._pairingActiveActionTimer, undefined);
  assert.equal(shell._pairingActiveActionRetries, 0);
  assert.equal(elements.get('[data-role="pairing-selection-controls"]').innerHTML, "");
});

test("successive pairing actions ignore stale status and render each terminal only once", async () => {
  let renders = 0;
  let renderedText = "";
  const status = {};
  Object.defineProperty(status, "textContent", {
    get: () => renderedText,
    set: (value) => { renderedText = value; renders += 1; },
  });
  const { shell } = await issue817Shell(async () => ({ state_revision: 1, data: {} }), new Map([
    ['[data-role="pairing-pair-status"]', status],
  ]));

  shell._pairingActiveActionID = "action-1";
  shell._pairingActiveActionTimer = { cleared: false };
  shell._pairingActiveActionRetries = 1;
  const firstTerminal = { action_id: "action-1", state: "terminal", outcome: "pin_rejected", expiry: new Date(Date.now() + 60_000).toISOString() };
  shell.renderPairingActiveAction(firstTerminal);
  assert.equal(renders, 1);
  assert.equal(shell._pairingActiveActionID, undefined);
  assert.equal(shell._pairingLastActiveAction, undefined);
  assert.equal(shell._pairingActiveActionTimer, undefined);
  assert.equal(shell._pairingActiveActionRetries, 0);
  shell.renderPairingActiveAction(firstTerminal);
  assert.equal(renders, 1, "first terminal rendered more than once");

  shell._pairingActiveActionID = "action-2";
  shell._pairingActiveActionTimer = { cleared: false };
  shell.renderPairingActiveAction(firstTerminal, "action-1");
  assert.equal(shell._pairingActiveActionID, "action-2", "stale first action retired the second action");
  assert.equal(shell._pairingLastActiveAction, undefined, "stale first action contaminated the second cache");
  shell.renderPairingActiveAction({ action_id: "action-2", state: "running", expiry: new Date(Date.now() + 60_000).toISOString() });
  assert.equal(shell._pairingLastActiveAction.action_id, "action-2");
  const secondTerminal = { action_id: "action-2", state: "terminal", outcome: "connection_started", expiry: new Date(Date.now() + 60_000).toISOString() };
  shell.renderPairingActiveAction(secondTerminal);
  const afterSecondTerminal = renders;
  shell.renderPairingActiveAction(secondTerminal);
  assert.equal(renders, afterSecondTerminal, "second terminal rendered more than once");
  assert.equal(shell._pairingActiveActionID, undefined);
  assert.equal(shell._pairingLastActiveAction, undefined);
  assert.equal(shell._pairingActiveActionRetries, 0);
});

test("status requests may retire only the action that was current when the request started", async (t) => {
  for (const staleActiveAction of [undefined, { action_id: "action-1", state: "terminal", outcome: "pin_required", expiry: new Date(Date.now() + 60_000).toISOString() }]) {
    await t.test(staleActiveAction ? "mismatched terminal" : "missing active action", async () => {
      let resolvePayload;
      const delayedPayload = new Promise((resolve) => { resolvePayload = resolve; });
      const { shell } = await issue817Shell(async () => delayedPayload);
      shell._pairingActiveActionID = "action-1";
      shell._pairingActiveActionTimer = { owner: "action-1", cleared: false };
      const delayedStatus = shell.refreshPairingStatus();

      shell.clearPairingActiveAction();
      const action2Timer = { owner: "action-2", cleared: false };
      shell._pairingActiveActionID = "action-2";
      shell._pairingLastActiveAction = { action_id: "action-2", state: "running" };
      shell._pairingActiveActionTimer = action2Timer;
      shell._pairingActiveActionRetries = 1;
      resolvePayload({ state_revision: 22, data: staleActiveAction ? { active_action: staleActiveAction } : {} });
      await delayedStatus;

      assert.equal(shell._pairingActiveActionID, "action-2");
      assert.equal(shell._pairingLastActiveAction.action_id, "action-2");
      assert.equal(shell._pairingActiveActionTimer, action2Timer);
      assert.equal(action2Timer.cleared, false);
      assert.equal(shell._pairingActiveActionRetries, 1);
    });
  }
});

test("terminal PIN outcomes and action expiry abort every pairing authority", async (t) => {
  for (const entry of [
    { name: "pin required", action: { action_id: "action-secret", state: "terminal", outcome: "pin_required", expiry: new Date(Date.now() + 60_000).toISOString() } },
    { name: "pin optional", action: { action_id: "action-secret", state: "terminal", outcome: "pin_optional", expiry: new Date(Date.now() + 60_000).toISOString() } },
    { name: "expired", action: { action_id: "action-secret", state: "running", expiry: new Date(Date.now() - 1).toISOString() } },
  ]) {
    await t.test(entry.name, async () => {
      const elements = issue848PairingElements();
      const { shell } = await issue817Shell(async () => ({ state_revision: 1, data: {} }), elements);
      primeIssue848PairingAuthority(shell);
      shell.renderPairingActiveAction(entry.action, "action-secret");
      assertIssue848PairingAuthorityCleared(shell, elements);
    });
  }

  await t.test("stale terminal cannot abort the next selection", async () => {
    const elements = issue848PairingElements();
    const { shell } = await issue817Shell(async () => ({ state_revision: 1, data: {} }), elements);
    shell._pairingActiveActionID = "action-2";
    shell._pairingSelection = { id: "selection-2" };
    shell._pairingPINRequested = true;
    shell.renderPairingActiveAction({ action_id: "action-1", state: "terminal", outcome: "pin_required", expiry: new Date(Date.now() + 60_000).toISOString() }, "action-1");
    assert.equal(shell._pairingActiveActionID, "action-2");
    assert.equal(shell._pairingSelection.id, "selection-2");
    assert.equal(shell._pairingPINRequested, true);
  });
});

test("no-PIN Connect may reselect after pin_required and submit one transient exact PIN", async () => {
  const ski = "c".repeat(40);
  const partners = { innerHTML: "" };
  const selectionControls = { innerHTML: "" };
  const selectSKI = { value: ski };
  const pinInput = { value: "" };
  const status = { textContent: "" };
  const connectBodies = [];
  let selectionCount = 0;
  let failNextConnect = false;
  const { shell, storageWrites } = await issue817Shell(async (operation, args) => {
    if (operation === "select") {
      selectionCount += 1;
      return { state_revision: 7 + selectionCount * 2 - 1, data: { outcome: "selected", selection_id: `selection-${selectionCount}` } };
    }
    if (operation === "connect" || operation === "connect_with_pin") {
      if (failNextConnect) {
        failNextConnect = false;
        throw new Error("ambiguous connect delivery");
      }
      const { idempotency_key, ...body } = args;
      connectBodies.push({ operation, ...body });
      return { state_revision: 7 + selectionCount * 2, data: { outcome: "connection_started", action_id: `action-${selectionCount}` } };
    }
    throw new Error(`unexpected operation ${operation}`);
  }, new Map([
    ['[data-role="pairing-pair-partners"]', partners],
    ['[data-role="pairing-selection-controls"]', selectionControls],
    ['[data-role="pairing-select-ski"]', selectSKI],
    ['[data-role="pairing-connect-pin"]', pinInput],
    ['[data-role="pairing-pair-status"]', status],
  ]));
  shell._pairingStateRevision = 7;

  await shell.selectPairingObservation("observation-1");
  assert.equal(shell._pairingSelection.id, "selection-1");
  assert.equal(shell._pairingPINRequested, false, "new selection starts from cleared PIN-request state");
  assert.match(selectionControls.innerHTML, /data-role="pairing-connect-pin"/, "optional PIN field is hidden for the initial active selection");
  await shell.connectPairingSelection();
  assert.deepEqual(connectBodies[0], { operation: "connect", selection_id: "selection-1", expected_state_revision: 8 });
  assert.equal(selectionControls.innerHTML, "", "successful Connect retained stale PIN/Connect controls");
  partners.innerHTML = '<article data-current-partner="marker">current partner content</article>';
  shell.renderPairingActiveAction({ action_id: "action-1", state: "terminal", outcome: "pin_required", expiry: new Date(Date.now() + 60_000).toISOString() }, "action-1");
  assert.equal(shell._pairingSelection, undefined);
  assert.equal(shell._pairingPINRequested, false);
  assert.equal(shell._pairingActiveActionID, undefined);
  assert.equal(pinInput.value, "");
  assert.equal(selectionControls.innerHTML, "", "terminal abort retained stale PIN/Connect controls");
  assert.match(partners.innerHTML, /data-current-partner="marker"/, "terminal abort replaced current partner content");

  selectSKI.value = ski;
  await shell.selectPairingObservation("observation-2");
  assert.equal(shell._pairingSelection.id, "selection-2");
  assert.equal(shell._pairingPINRequested, false, "terminal outcome leaked into the successor selection");
  assert.match(selectionControls.innerHTML, /data-role="pairing-connect-pin"/, "optional PIN field is hidden after reselect");
  pinInput.value = "A1b2C3d4";
  await shell.connectPairingSelection();
  assert.deepEqual(connectBodies, [
    { operation: "connect", selection_id: "selection-1", expected_state_revision: 8 },
    { operation: "connect_with_pin", selection_id: "selection-2", expected_state_revision: 10, pin: "A1b2C3d4" },
  ]);
  assert.equal(pinInput.value, "");
  assert.equal(selectionControls.innerHTML, "", "PIN Connect retained stale controls");
  assert.equal(connectBodies.filter((body) => Object.hasOwn(body, "pin")).length, 1);
  assert.equal(storageWrites.length, 0);

  pinInput.value = "DEADBEEF";
  await assert.rejects(shell.connectPairingSelection(), /no active partner selection/);
  assert.equal(pinInput.value, "", "stale Connect click retained a PIN after selection retirement");

  selectSKI.value = ski;
  await shell.selectPairingObservation("observation-3");
  assert.match(selectionControls.innerHTML, /data-pairing-action="connect"/);
  failNextConnect = true;
  await assert.rejects(shell.connectPairingSelection(), /ambiguous connect delivery/);
  assert.equal(shell._pairingSelection, undefined);
  assert.equal(selectionControls.innerHTML, "", "ambiguous Connect retained stale controls");
  assert.equal(pinInput.value, "");
  shell.abortPairingFlow();
});

function issue848Deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

function issue848AsyncFlowElements() {
  const elements = issue848PairingElements();
  elements.set('[data-role="pairing-pair-partners"]', { innerHTML: "partner-marker", addEventListener() {} });
  elements.get('[data-role="pairing-selection-controls"]').innerHTML = "";
  elements.get('[data-role="pairing-select-ski"]').value = "d".repeat(40);
  elements.get('[data-role="pairing-connect-pin"]').value = "";
  return elements;
}

test("late Select and Connect completions cannot escape pairing retirement boundaries", async (t) => {
  const boundaries = {
    "navigate links": (shell) => shell.switchPairingWorkspace("links"),
    "navigate topology": (shell) => shell.switchPairingWorkspace("topology"),
    "visibility loss": (shell) => shell.clearPairingVisibilityAuthority(),
    "component disconnect": (shell) => { shell.endBootstrapLifecycle = () => {}; shell.disconnectedCallback(); },
    "leave Pairing component": (shell) => { shell._activeSectionTarget = "section-pairing"; shell.querySelectorAll = () => []; shell.activateSection("section-registry"); },
  };

  for (const requestKind of ["select", "connect"]) {
    for (const [boundaryName, retire] of Object.entries(boundaries)) {
      await t.test(`${requestKind} then ${boundaryName}`, async () => {
        const deferred = issue848Deferred();
        const sent = issue848Deferred();
        const elements = issue848AsyncFlowElements();
        const { shell } = await issue817Shell(async () => { sent.resolve(); return deferred.promise; }, elements);
        shell._pairingWorkspace = "pair";
        shell._pairingStateRevision = 20;
        let pending;
        if (requestKind === "select") {
          pending = shell.selectPairingObservation("observation-late");
        } else {
          shell._pairingSelection = { id: "selection-late" };
          shell.renderPairingSelectionControls();
          pending = shell.connectPairingSelection();
          assert.equal(elements.get('[data-role="pairing-selection-controls"]').innerHTML, "", "Connect did not consume controls synchronously");
        }

        await sent.promise;
        retire(shell);
        deferred.resolve(requestKind === "select"
          ? { state_revision: 21, data: { outcome: "selected", selection_id: "selection-late" } }
          : { state_revision: 21, data: { outcome: "connection_started", action_id: "action-late" } });
        await pending;

        assert.equal(shell._pairingStateRevision, 20, "a stale reply moved the revision this page acts on");
        assert.equal(shell._pairingSelection, undefined);
        assert.equal(elements.get('[data-role="pairing-selection-controls"]').innerHTML, "");
        assert.equal(shell._pairingActiveActionID, undefined);
        assert.equal(shell._pairingLastActiveAction, undefined);
        assert.equal(shell._pairingActiveActionTimer, undefined);
        assert.equal(shell._pairingPendingMutation, undefined);
      });
    }
  }
});

test("late predecessor Select and Connect completions cannot overwrite a successor flow", async (t) => {
  await t.test("Select predecessor", async () => {
    const predecessor = issue848Deferred();
    const sent = issue848Deferred();
    const elements = issue848AsyncFlowElements();
    const { shell } = await issue817Shell(async (operation, args) => {
      if (args.observation_id === "observation-1") {
        sent.resolve();
        return predecessor.promise;
      }
      return { state_revision: 32, data: { outcome: "selected", selection_id: "selection-2" } };
    }, elements);
    shell._pairingStateRevision = 30;
    const first = shell.selectPairingObservation("observation-1");
    await sent.promise;
    elements.get('[data-role="pairing-select-ski"]').value = "e".repeat(40);
    await shell.selectPairingObservation("observation-2");
    assert.equal(shell._pairingSelection.id, "selection-2");
    predecessor.resolve({ state_revision: 31, data: { outcome: "selected", selection_id: "selection-1" } });
    await first;
    assert.equal(shell._pairingSelection.id, "selection-2");
    assert.match(elements.get('[data-role="pairing-selection-controls"]').innerHTML, /data-pairing-action="connect"/);
  });

  await t.test("Connect predecessor", async () => {
    const predecessor = issue848Deferred();
    const sent = issue848Deferred();
    const elements = issue848AsyncFlowElements();
    const { shell } = await issue817Shell(async (operation, args) => {
      if (args.selection_id === "selection-1") {
        sent.resolve();
        return predecessor.promise;
      }
      return { state_revision: 42, data: { outcome: "selected", selection_id: "selection-2" } };
    }, elements);
    shell._pairingStateRevision = 40;
    shell._pairingSelection = { id: "selection-1" };
    shell.renderPairingSelectionControls();
    const first = shell.connectPairingSelection();
    await sent.promise;
    assert.equal(elements.get('[data-role="pairing-selection-controls"]').innerHTML, "");
    elements.get('[data-role="pairing-select-ski"]').value = "f".repeat(40);
    await shell.selectPairingObservation("observation-2");
    assert.equal(shell._pairingSelection.id, "selection-2");
    predecessor.resolve({ state_revision: 41, data: { outcome: "connection_started", action_id: "action-1" } });
    await first;
    assert.equal(shell._pairingSelection.id, "selection-2");
    assert.equal(shell._pairingActiveActionID, undefined);
    assert.equal(shell._pairingActiveActionTimer, undefined);
    assert.match(elements.get('[data-role="pairing-selection-controls"]').innerHTML, /data-pairing-action="connect"/);
  });
});

test("pairing methods come from the node that opens the pairing window", async (t) => {
  const answered = { state_revision: 5, data: { snapshot_id: "snapshot-1", nodes: [] } };
  // Each foreign method differs from the pairing node in one field of the key.
  for (const [field, foreign] of Object.entries({
    namespace: memberKey("other", "c", pairingNode, "walk"),
    instance: memberKey("fixture", "d", pairingNode, "walk"),
    node: memberKey("fixture", "c", otherNode, "walk"),
  })) {
    await t.test(`another ${field}`, async () => {
      const calls = [];
      const { shell } = await issue817Shell(async (operation, args) => {
        calls.push({ operation, args });
        return answered;
      }, new Map(), [{ withdrawn: false, key: foreign }, ...pairingMethods()]);
      await shell.loadPairingTopologyRoot("live-1");
      assert.deepEqual(calls, [{ operation: "topology", args: { partner_id: "live-1", request: "root" } }]);
    });
  }

  const own = (local, withdrawn = false) => ({ withdrawn, key: memberKey("fixture", "c", pairingNode, local) });
  const withoutBrowse = pairingMethods().filter(({ key }) => key.local !== "browse");
  for (const [name, methods] of Object.entries({
    "no topology read": withoutBrowse,
    "a withdrawn topology read": [...withoutBrowse, own("browse", true)],
    "two candidate reads": [...pairingMethods(), own("walk")],
  })) {
    await t.test(name, async () => {
      const calls = [];
      const { shell } = await issue817Shell(async (...call) => { calls.push(call); return answered; }, new Map(), methods);
      await assert.rejects(shell.loadPairingTopologyRoot("live-1"), /the driver declares no topology read/);
      assert.equal(calls.length, 0);
    });
  }

  await t.test("no driver serves pairing", async () => {
    const calls = [];
    const { shell } = await issue817Shell(async (...call) => { calls.push(call); return answered; }, new Map(), pairingMethods().filter(({ key }) => key.namespace === "other"));
    await assert.rejects(shell.refreshPairingStatus(), /no hosted driver serves pairing/);
    assert.equal(calls.length, 0);
  });
});

test("a failure that the driver reports ends the pending action and names its code", async () => {
  const status = { textContent: "" };
  const { shell } = await issue817Shell(async () => ({ state_revision: 10, data: { outcome: "" }, error: { code: "state_conflict" } }), new Map([
    ['[data-role="pairing-pair-status"]', status],
  ]));
  shell._pairingStateRevision = 9;
  const failure = await shell.openPairingWindow().catch((error) => error);
  assert.equal(failure.message, "state_conflict");
  assert.equal(shell._pairingPendingMutation, undefined);
  assert.equal(shell._pairingStateRevision, 9, "a failed action moved the revision this page acts on");
  shell.showPairingError(failure);
  assert.equal(status.textContent, "Pairing: state_conflict");
});

test("no mutation is sent without a state revision", async () => {
  const { shell, requests } = await issue817Shell(async () => ({ state_revision: 1, data: {} }));
  shell._pairingCandidate = { remote_ski: "a".repeat(40) };
  shell._pairingUntrustArmedID = "partner-1";
  shell._pairingSelection = { id: "selection-1" };
  for (const act of [
    () => shell.openPairingWindow(), () => shell.closePairingWindow(), () => shell.confirmPairingCandidate("a".repeat(40)),
    () => shell.cancelPairingCandidate(), () => shell.retryPairingPartner("partner-1"), () => shell.untrustPairingPartner("partner-1"),
    () => shell.connectPairingSelection(),
  ]) await assert.rejects(act(), /refresh the pairing state first/);
  assert.equal(requests.length, 0);
});

test("a flow retired during the method lookup sends no call", async () => {
  const calls = [];
  const { shell } = await issue817Shell(async (...call) => { calls.push(call); return { state_revision: 2, data: {} }; });
  shell._pairingStateRevision = 1;
  shell._pairingSelection = { id: "selection-1" };
  const pending = shell.connectPairingSelection();
  shell.abortPairingFlow();
  assert.equal((await pending).pairingStale, true);
  assert.equal(calls.length, 0);
});
