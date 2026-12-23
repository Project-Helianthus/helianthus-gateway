import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import vm from "node:vm";

test("PV browser call uses the fixed Portal route", async () => {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const source = await readFile(path.resolve(here, "../src/app.js"), "utf8");
  assert.match(source, /api\/v1\/semantic\/pv\/current/);
  assert.match(source, /setInterval\(\(\) => this\.refreshPV\(\), 5000\)/);
  assert.doesNotMatch(source, /portal-pv-m2m-url|m2m-graphql-listen/);
});

async function loadPortalShell() {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const sourcePath = path.resolve(here, "../src/app.js");
  const source = await readFile(sourcePath, "utf8");
  const cleared = [];
  const sandbox = {
    console: { error() {}, log() {}, warn() {} },
    document: { documentElement: { setAttribute() {} }, removeEventListener() {} },
    customElements: { define() {} },
    HTMLElement: class {},
    localStorage: { getItem() { return null; }, setItem() {} },
    clearInterval(value) { cleared.push(value); },
    clearTimeout() {},
    setInterval() { return {}; },
    setTimeout,
    AbortController,
    URLSearchParams,
    TextDecoder,
  };
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(`${source}\n;globalThis.__PortalShell = PortalShell;`, sandbox, { filename: sourcePath });
  return { PortalShell: sandbox.__PortalShell, sandbox, cleared, source };
}

test("PV panel follows its capability", async () => {
  const { PortalShell } = await loadPortalShell();
  for (const semanticPV of [false, true]) {
    const pvPanel = { hidden: false };
    const shell = new PortalShell();
    shell.querySelector = (selector) => selector === '[data-role="pv-panel"]' ? pvPanel : null;
    shell.applyPVCapabilityState({ semantic_pv: semanticPV });
    assert.equal(pvPanel.hidden, !semanticPV, `semantic_pv=${semanticPV}`);
  }
});

test("PV polling interval is cleared during teardown", async () => {
  const { PortalShell, cleared, source } = await loadPortalShell();
  assert.match(source, /if \(this\.pvInterval\)[\s\S]*clearInterval\(this\.pvInterval\)[\s\S]*this\.pvInterval = undefined/);
  const shell = new PortalShell();
  const interval = {};
  shell.pvInterval = interval;
  shell.endBootstrapLifecycle = () => {};
  shell.clearPairingVisibilityAuthority = () => {};
  shell.clearPairingTopologyTree = () => {};
  shell.clearPairingPendingMutation = () => {};
  shell.disconnectedCallback();
  assert.ok(cleared.includes(interval));
  assert.equal(shell.pvInterval, undefined);
});
