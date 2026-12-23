"""Offline source contract for the composed metrics route; no scrape is implied."""
import copy
import json
import os
import re
from pathlib import Path
import subprocess
import tempfile

import pytest

ROOT = Path(__file__).resolve().parents[1]
PAGE = "docs/observability/semantic-prometheus-coverage.md"
PUBLIC_MAIN = "https://github.com/Project-Helianthus/helianthus-gateway/blob/main/"
# The driver renders one family; the gateway appends its text unchanged.
DRIVER_SOURCE = "helianthus-modbusreg/driver"
DRIVER_LINK = "https://github.com/Project-Helianthus/helianthus-modbusreg/tree/main/driver"
# The unit label of each registry unit in the semantic metric table. A state (no
# unit) and a ratio have no label.
UNIT_LABELS = {
    "unit.ampere": "amperes", "unit.cubic_metre_per_second": "cubic_meters_per_second", "unit.hertz": "hertz",
    "unit.joule": "joules", "unit.kelvin": "kelvin", "unit.volt": "volts", "unit.volt_ampere": "volt_amperes",
    "unit.volt_ampere_reactive": "vars", "unit.watt": "watts",
}
SOURCES = [
    "bus_observability_store.go", "bus_observability_host_metrics.go", "runtime_transport_metrics.go",
    "baud_observation_metrics.go", "semantic_prometheus.go", "prometheus_writer.go",
    "internal/semanticmetrics/metrics.go",
    "cmd/gateway/semantic_metrics_runtime.go", "cmd/gateway/gateway_http_server.go",
    "cmd/gateway/gateway_http_control_plane.go", "cmd/gateway/gateway_http_providers.go",
    "semantic_prometheus_text.go", "semantic_prometheus_native.go",
]
HOST_DISPATCHER = ("bus_observability_host_metrics.go", "RenderPrometheus")
# The bus owner renders its own families in the pinned engine package.
ENGINE_MODULE = "github.com/Project-Helianthus/helianthus-ebusgo"
ENGINE_MAIN = "https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/"
ENGINE_SOURCES = ["engine/bus_observability_metrics.go", "engine/bus_observability_watch_efficiency.go"]


def composed_module(alias):
    """The module of the driver that the composition file imports under alias."""
    text = (ROOT / "cmd/gateway/drivers.go").read_text()
    found = re.findall(rf'(?m)^\s*{alias}\s+"(github\.com/Project-Helianthus/[^"/]+)/driver"$', text)
    assert len(found) == 1, f"composed driver import not found: {alias}"
    return found[0]


# The same driver writes the adapter families behind its engine text.
ADAPTER_MODULE = composed_module("heating")
ADAPTER_PREFIX = ADAPTER_MODULE.rsplit("/", 1)[1] + "/driver/"
# The driver files are found by the method they define.
ADAPTER_METHODS = ("adapterMetrics", "BusMetrics")
SHARED_WRITER_SOURCES = {
    "writeRolloutMetrics": HOST_DISPATCHER[0],
    "writeEnergyBroadcastMetrics": HOST_DISPATCHER[0],
}

# Parse Go syntax rather than treating literal name matches as an output graph.
# The dynamic writer and format sites below are resolved explicitly, fail closed.
ANALYZER = r'''
package main
import("bytes"; "encoding/json"; "go/ast"; "go/format"; "go/parser"; "go/token"; "os"; "strconv")
type Call struct { Source, Function, Method string; Args []string; Guards []string }
type Result struct { Calls []Call; Fields map[string]string; Units map[string]string; Expvar map[string]string; Consts map[string]string }
func main() {
 r:=Result{Fields:map[string]string{}, Units:map[string]string{}, Expvar:map[string]string{}, Consts:map[string]string{}}
 for _,path:=range os.Args[1:] {
  fs:=token.NewFileSet(); f,e:=parser.ParseFile(fs,path,nil,0); if e!=nil { panic(e) }
  text:=func(n ast.Node) string { var b bytes.Buffer; format.Node(&b,fs,n); return b.String() }
  ast.Inspect(f,func(n ast.Node) bool {
   v,ok:=n.(*ast.ValueSpec); if !ok {return true}
   for _,value:=range v.Values { cl,ok:=value.(*ast.CompositeLit); if !ok || len(v.Names)==0 || v.Names[0].Name!="metrics" {continue}
    for _,elt:=range cl.Elts { row,ok:=elt.(*ast.CompositeLit); if !ok || len(row.Elts)<4 {panic("uncovered metric table shape")}; a,_:=strconv.Unquote(text(row.Elts[0])); b,_:=strconv.Unquote(text(row.Elts[1])); u,e:=strconv.Unquote(text(row.Elts[3])); if a=="" || b=="" || e!=nil {panic("dynamic table entry")}; r.Fields[a]=b; r.Units[a]=u }
   }; return true
  })
  for _,decl:=range f.Decls { fn,ok:=decl.(*ast.FuncDecl); if !ok {continue}
   stack:=[]ast.Node{}
   ast.Inspect(fn.Body,func(n ast.Node) bool {
    if n==nil {stack=stack[:len(stack)-1]; return false}; stack=append(stack,n)
    if v,ok:=n.(*ast.ValueSpec); ok && len(v.Names)==len(v.Values) {
     for i,value:=range v.Values { if basic,ok:=value.(*ast.BasicLit); ok && basic.Kind==token.STRING { r.Consts[path+":"+fn.Name.Name+":"+v.Names[i].Name],_=strconv.Unquote(basic.Value) } }
    }
    c,ok:=n.(*ast.CallExpr); if !ok {return true}; method:=text(c.Fun)
    args:=[]string{}; for _,a:=range c.Args {args=append(args,text(a))}
    guards:=[]string{}; for i,parent:=range stack[:len(stack)-1] {
     if branch,ok:=parent.(*ast.IfStmt); ok {
      child:=stack[i+1]
      if child==branch.Body {guards=append(guards,text(branch.Cond))}
      if child==branch.Else {guards=append(guards,"!("+text(branch.Cond)+")")}
     }
    }
    r.Calls=append(r.Calls,Call{path,fn.Name.Name,method,args,guards}); return true
   })
  }
  ast.Inspect(f, func(n ast.Node) bool {
   call, ok := n.(*ast.CallExpr)
   if !ok { return true }
   callee, ok := call.Fun.(*ast.SelectorExpr)
   if !ok { return true }
   receiver, ok := callee.X.(*ast.Ident)
   if !ok { return true }
   var constructor ast.Expr
   switch {
   case receiver.Name == "expvar" && len(call.Args) == 1:
    constructor = callee
   case receiver.Name == "processmetrics" && callee.Sel.Name == "Registered" && len(call.Args) == 2:
    constructor = call.Args[1]
   default:
    return true
   }
   selector, ok := constructor.(*ast.SelectorExpr)
   if !ok { return true }
   pkg, ok := selector.X.(*ast.Ident)
   if !ok || pkg.Name != "expvar" { return true }
   name, err := strconv.Unquote(text(call.Args[0]))
   if err == nil { r.Expvar[name] = selector.Sel.Name }
   return true
  })
 }
 json.NewEncoder(os.Stdout).Encode(r)
}
'''


def literal(expr):
    return json.loads(expr)


def store_renderer_guards(analysis):
    """Record the conditions on the calls that compose the store's output."""
    methods = SHARED_WRITER_SOURCES.keys() | {
        "writeSemanticMetrics", "writeTransportRuntimeMetrics", "store.owned.source.BusMetrics", "buffer.WriteString",
        "refreshEnergy"}
    result = {}
    for c in analysis["Calls"]:
        caller = c["Source"], c["Function"]
        if caller == HOST_DISPATCHER and c["Method"] in methods:
            calls = result.setdefault(":".join(caller), {})
            assert c["Method"] not in calls, f"multiple renderer calls: {caller}: {c['Method']}"
            calls[c["Method"]] = c["Guards"]
    return result


def sample_guards(call, host_calls):
    guards = set(call["Guards"])
    if SHARED_WRITER_SOURCES.get(call["Function"]) == call["Source"]:
        # Follow the host renderer to the extracted blocks.
        assert call["Function"] in host_calls, f"missing host renderer call: {call['Function']}"
        guards.update(host_calls[call["Function"]])
    return guards


def adapter_families(analysis):
    """Resolve the driver's adapter writers, reached from the metrics read; fail closed."""
    calls = [c for c in analysis["Calls"] if c["Source"].startswith(ADAPTER_PREFIX)]
    if not calls:
        return {}
    read = {c["Method"] for c in calls if c["Function"] == "BusMetrics"}
    assert {"f.adapterMetrics", "acquired.BusMetrics"} <= read, "driver metrics read no longer composes both texts"
    composed = {c["Method"].removeprefix("w.") for c in calls
                if c["Function"] == "adapterMetrics" and c["Method"].startswith("w.write")}
    # The generic writers forward the name of their caller.
    generic = ("counter", "labelled", "family", "sample")
    writers = [c for c in calls if c["Method"].startswith("w.") and c["Method"].removeprefix("w.") in generic
               and c["Function"] not in generic]
    assert {c["Function"] for c in writers} == composed, "driver adapter writers and composed calls differ"
    families, named_samples, named_families = {}, [], []
    for c in writers:
        method, args = c["Method"].removeprefix("w."), c["Args"]
        if method == "sample":
            named_samples.append((c["Function"], args[0]))
            continue
        if method == "family":
            name = analysis["Consts"][f"{c['Source']}:{c['Function']}:{args[0]}"]
            kind, labels = literal(args[1]), []
            named_families.append((c["Function"], args[0]))
        else:
            name, kind = literal(args[0]), "counter"
            labels = [literal(args[2])] if method == "labelled" else []
        assert name not in families, f"duplicate declaration: {name}"
        families[name] = dict(type=kind, source=c["Source"], labels=labels, source_guards=sorted(c["Guards"]))
    assert named_samples == named_families, "driver family without its sample"
    return families


def expected_families(analysis):
    """Resolve literal writer sites and the two finite dynamic renderers."""
    families = {}
    samples = {}
    guards = {}
    host_calls = store_renderer_guards(analysis).get(":".join(HOST_DISPATCHER), {})
    for c in analysis["Calls"]:
        method, args = c["Method"], c["Args"]
        if method.endswith(".writeType"):
            name, kind = map(literal, args)
            assert name not in families, f"duplicate declaration: {name}"
            families[name] = dict(type=kind, source=c["Source"])
        if method.endswith((".writeGaugeSample", ".writeCounterSample")) or method == "emit":
            if args[0] == "name":
                assert (c["Source"], c["Function"], method, args) == (
                    "semantic_prometheus.go", "writeSemanticMetrics", "w.writeGaugeSample",
                    ["name", "value", "labels"]), "uncovered dynamic writer"
                continue
            name = literal(args[0])
            sample = args[2]
            if sample.startswith("nativePointLabels("):
                sample = 'labelMap("protocol", "x", "device", "x", "index", "x", "point", "x", "unit", "x", "driver_instance", "x")'
            samples.setdefault(name, []).append(sample)
            # Only conditions shared by every alternative emission are guards.
            path_guards = sample_guards(c, host_calls)
            if name in guards:
                guards[name].intersection_update(path_guards)
            else:
                guards[name] = path_guards
    assert set(samples) == set(families), "sample without a declared family"
    for name, row in families.items():
        assert name in samples, f"declaration without resolved sample: {name}"
        row["source_guards"] = sorted(guards[name])
        labels = sorted(set().union(*(sample_labels(x, name) for x in samples[name])))
        native_order = ["protocol", "device", "index", "point", "unit", "driver_instance"]
        if name.startswith("helianthus_native_") and labels:
            assert labels == sorted(native_order), name
            labels = native_order
        row["labels"] = labels
    for field, name in analysis["Fields"].items():
        assert name not in families
        unit = analysis["Units"][field]
        assert unit in {"", "unit.ratio"} or unit in UNIT_LABELS, f"{name}: unit without a label: {unit}"
        label = UNIT_LABELS.get(unit)
        families[name] = dict(type="gauge", source="internal/semanticmetrics/metrics.go", labels=["slot", "unit"] if label else ["slot"], field=field, constant_unit=label)
    adapter = adapter_families(analysis)
    assert not set(adapter) & set(families), "adapter family declared twice"
    families.update(adapter)
    families["helianthus_semantic_field_available"] = dict(
        type="gauge", source="internal/semanticmetrics/metrics.go", labels=["domain", "field", "slot"])
    families["helianthus_huawei_transport_events_total"] = dict(
        type="counter", source=DRIVER_SOURCE, labels=["family", "function", "outcome"])
    return families


def semantic_fact_base_labels():
    """Read the fixed label keys from the production helper body."""
    text = (ROOT / "semantic_prometheus.go").read_text()
    start = text.index("func semanticFactLabels(")
    body = text[start:text.index("\nfunc ", start + 1)]
    call = re.search(r"labelMap\(([^\n]*)\)", body)
    assert call, "semanticFactLabels no longer builds labels with labelMap"
    keys = {literal(x) for x in split_top_level(call.group(1))[::2] if x.startswith('"')}
    keys |= set(re.findall(r'labels\["([a-z_]+)"\]\s*=', body))
    assert keys == {"pack", "fact", "resource", "resource_kind", "dimension", "connector"}, "unexpected semanticFactLabels shape"
    return keys


def split_top_level(value):
    result, start, depth, quoted, escaped = [], 0, 0, False, False
    for i, char in enumerate(value):
        if quoted:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            quoted = True
        elif char in "({[":
            depth += 1
        elif char in ")}]":
            depth -= 1
        elif char == "," and depth == 0:
            result.append(value[start:i].strip()); start = i + 1
    if value[start:].strip():
        result.append(value[start:].strip())
    return result


def sample_labels(expr, name):
    if expr == "nil":
        return set()
    # Label arguments are Go expressions; commas inside nested calls are ignored.
    def split_args(value):
        result, start, depth, quoted, escaped = [], 0, 0, False, False
        for i, char in enumerate(value):
            if quoted:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == '"':
                    quoted = False
            elif char == '"':
                quoted = True
            elif char in "({[":
                depth += 1
            elif char in ")}]":
                depth -= 1
            elif char == "," and depth == 0:
                result.append(value[start:i].strip()); start = i + 1
        if value[start:].strip():
            result.append(value[start:].strip())
        return result
    if expr.startswith("labelMap("):
        args = split_args(expr[len("labelMap("):-1])
        assert len(args) % 2 == 0
        return {literal(x) for x in args[::2]}
    base = semantic_fact_base_labels()
    if expr == "labels":
        assert name == "helianthus_semantic_fact_state"
        return base | {"qualification", "promotion", "quality", "availability", "freshness"}
    assert expr.startswith("semanticFactLabels("), f"uncovered label builder: {expr}"
    args = split_args(expr[len("semanticFactLabels("):-1])
    return base | {literal(x) for x in args[2::2]}


@pytest.fixture(scope="module")
def inspect_go():
    scratch = ROOT / ".tmp"
    scratch.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch) as directory:
        helper = Path(directory) / "inspect.go"
        helper.write_text(ANALYZER)
        env = dict(os.environ, GO111MODULE="off", GOWORK="off", GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local")
        # Compile the stdlib-only parser independently of gateway dependencies.
        exe = Path(directory) / "inspect"
        built = subprocess.run(["go", "build", "-buildvcs=false", "-o", str(exe), str(helper)], cwd=ROOT, env=env, capture_output=True, text=True, timeout=90)
        assert built.returncode == 0, built.stderr
        def inspect(paths, overrides=None):
            inputs = {str((overrides or {}).get(str(path), path)): str(path) for path in paths}
            parsed = subprocess.run([str(exe), *inputs], cwd=ROOT, env=env, capture_output=True, text=True, timeout=30)
            assert parsed.returncode == 0, parsed.stderr
            result = json.loads(parsed.stdout)
            for call in result["Calls"]:
                call["Source"] = inputs[call["Source"]]
            constants = (key.rsplit(":", 2) + [value] for key, value in result["Consts"].items())
            result["Consts"] = {f"{inputs[path]}:{function}:{name}": value for path, function, name, value in constants}
            return result
        yield inspect


def pinned_module_dir(module, env):
    found = subprocess.run(["go", "mod", "download", "-json", module], cwd=ROOT, env=env, capture_output=True, text=True, timeout=300)
    assert found.returncode == 0, f"the pinned module is not available: {found.stdout}{found.stderr}"
    return Path(json.loads(found.stdout)["Dir"])


def pinned_engine_sources(**overrides):
    """Locate the pinned engine and adapter sources; fetch a module when the cache lacks it."""
    env = {**os.environ, "GOWORK": "off", "GOFLAGS": "-mod=readonly", **overrides}
    directory = pinned_module_dir(ENGINE_MODULE, env)
    sources = {source: directory / source for source in ENGINE_SOURCES}
    driver = sorted((pinned_module_dir(ADAPTER_MODULE, env) / "driver").glob("*.go"))
    for method in ADAPTER_METHODS:
        files = [path for path in driver if not path.name.endswith("_test.go")
                 and f"func (f *Factory) {method}(" in path.read_text()]
        assert len(files) == 1, f"the pinned driver defines {method} in {len(files)} files"
        sources[ADAPTER_PREFIX + files[0].name] = files[0]
    return sources


@pytest.fixture(scope="module")
def engine():
    return pinned_engine_sources()


def test_engine_sources_resolve_from_an_empty_module_cache(engine, tmp_path):
    # The populated download cache serves as the proxy, so this needs no network.
    found = subprocess.run(["go", "env", "GOMODCACHE"], cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert found.returncode == 0, found.stderr
    proxy = (Path(found.stdout.strip()) / "cache" / "download").as_uri()
    empty = tmp_path / "modcache"
    fetched = pinned_engine_sources(GOMODCACHE=str(empty), GOPROXY=proxy, GOFLAGS="-mod=readonly -modcacherw")
    assert fetched.keys() == engine.keys()
    for source, path in fetched.items():
        assert path.is_relative_to(empty)
        assert path.read_bytes() == engine[source].read_bytes()


@pytest.fixture(scope="module")
def analysis(inspect_go, engine):
    return inspect_go(SOURCES + list(engine), engine)


def test_guards_require_every_emission_path(inspect_go, tmp_path):
    source = tmp_path / "guards.go"
    source.write_text('''package fixture
func render() {
 w.writeType("branches", "gauge")
 w.writeType("unconditional", "gauge")
 w.writeType("nested", "gauge")
 w.writeType("negative", "gauge")
 if connected {
  w.writeGaugeSample("branches", 1, nil)
  w.writeGaugeSample("unconditional", 0, nil)
 } else {
  w.writeGaugeSample("branches", 0, nil)
  w.writeGaugeSample("negative", 1, nil)
 }
 w.writeGaugeSample("unconditional", 1, nil)
 if enabled {
  if connected { w.writeGaugeSample("nested", 1, nil) } else { w.writeGaugeSample("nested", 0, nil) }
 }
}
''')
    families = expected_families(inspect_go([source]))
    assert families["branches"]["source_guards"] == []
    assert families["unconditional"]["source_guards"] == []
    assert families["nested"]["source_guards"] == ["enabled"]
    assert families["negative"]["source_guards"] == ["!(connected)"]


def test_current_alternative_emissions_have_no_common_guard(analysis):
    families = expected_families(analysis)
    assert families["ebus_passive_tap_connected"]["source_guards"] == []
    assert families["helianthus_semantic_projection_available"]["source_guards"] == []


def validate(inventory, page, analysis):
    expected = expected_families(analysis)
    rows = inventory["families"]
    assert len(rows) == len({r["name"] for r in rows}), "duplicate family"
    assert {r["name"] for r in rows} == set(expected), "rendered family inventory mismatch"
    for row in rows:
        for key, value in expected[row["name"]].items():
            assert (row.get(key) if key == "constant_unit" else row[key]) == value, f"{row['name']}: wrong {key}"
        for key in ("enablement", "omission", "production", "owner_page"):
            assert row.get(key), f"{row['name']}: missing {key}"
        assert row["owner_page"] == PAGE
        assert table_row(row) in page, f"documentation drift: {row['name']}"
    section = page.split("## Complete composed route inventory", 1)[1].split("## Adapter telemetry is expvar-only", 1)[0]
    actual_rows = {line for line in section.splitlines() if line.startswith("| `")}
    assert actual_rows == {table_row(row) for row in rows}, "unlisted documentation family"
    # The driver module registers the adapter telemetry; the gateway declares none.
    assert not [name for name in analysis["Expvar"] if name.startswith("ebus_adapter_")]
    expvar = inventory["expvar_only"]
    assert not (set(expvar) & set(expected))
    assert inventory["renderer_calls"] == renderer_calls(analysis), "renderer composition changed; retrace output paths"
    assert inventory["store_renderer_guards"] == store_renderer_guards(analysis), "store renderer call guards changed"
    for name in expvar:
        assert f"`{name}`" in page
    assert inventory["evidence"] == "Proven: source renderer support; no scrape or physical qualification inferred"


def table_row(row):
    labels = ", ".join(f"`{x}`" for x in row["labels"]) or "none"
    main = ENGINE_MAIN if row["source"] in ENGINE_SOURCES else PUBLIC_MAIN
    link = DRIVER_LINK if row["source"] == DRIVER_SOURCE else main + row["source"]
    if row["source"].startswith(ADAPTER_PREFIX):
        link = f"https://{ADAPTER_MODULE}/blob/main/driver/{row['source'].removeprefix(ADAPTER_PREFIX)}"
    return f"| `{row['name']}` | {row['type']} | {labels} | {row['enablement']} | {row['omission']} | {row['production']} | [{Path(row['source']).name}]({link}) |"


def test_inventory_and_documentation(analysis):
    validate(json.loads((ROOT / "docs/metrics-inventory.json").read_text()), (ROOT / PAGE).read_text(), analysis)


def test_retired_interlock_metrics_are_absent(analysis):
    families = expected_families(analysis)
    assert "helianthus_infrastructure_interlock_active" not in families
    assert {family.get("field") for family in families.values()}.isdisjoint({
        "storage.status.interlock",
        "evse.status.interlock",
        "infrastructure.status.interlock",
    })


@pytest.mark.parametrize(("mutation", "rejection"), [
    ("missing_family", "rendered family inventory mismatch"),
    ("expvar_promotion", "rendered family inventory mismatch"),
    ("wrong_type", "ebus_frames_observed_total: wrong type"),
    ("missing_enablement", "ebus_bus_busy_ratio: missing enablement"),
    ("wrong_labels", "ebus_errors_total: wrong labels"),
    ("missing_dynamic_field", "rendered family inventory mismatch"),
    ("wrong_source", "ebus_frames_observed_total: wrong source"),
])
def test_independent_negative_inventory_mutations(analysis, mutation, rejection):
    inventory = json.loads((ROOT / "docs/metrics-inventory.json").read_text())
    if mutation == "missing_family":
        inventory["families"] = [r for r in inventory["families"] if r["name"] != "ebus_frames_observed_total"]
    elif mutation == "expvar_promotion":
        inventory["families"].append(dict(inventory["families"][0], name="ebus_adapter_info_health"))
    elif mutation == "wrong_type":
        next(r for r in inventory["families"] if r["name"] == "ebus_frames_observed_total")["type"] = "gauge"
    elif mutation == "missing_enablement":
        next(r for r in inventory["families"] if r["name"] == "ebus_bus_busy_ratio")["enablement"] = ""
    elif mutation == "wrong_labels":
        next(r for r in inventory["families"] if r["name"] == "ebus_errors_total")["labels"] = []
    elif mutation == "missing_dynamic_field":
        inventory["families"] = [r for r in inventory["families"] if r["name"] != "helianthus_thermal_action_state"]
    else:
        next(r for r in inventory["families"] if r["name"] == "ebus_frames_observed_total")["source"] = "runtime_transport_metrics.go"
    # Keep documentation parity valid so it cannot mask a missing validator check.
    page = (ROOT / PAGE).read_text()
    before, section = page.split("## Complete composed route inventory", 1)
    section, after = section.split("## Adapter telemetry is expvar-only", 1)
    section = re.sub(r"(?m)^\| `[^\n]*\n?", "", section)
    section += "\n".join(table_row(row) for row in inventory["families"]) + "\n\n"
    page = before + "## Complete composed route inventory" + section + "## Adapter telemetry is expvar-only" + after
    assert {line for line in section.splitlines() if line.startswith("| `")} == {
        table_row(row) for row in inventory["families"]
    }
    with pytest.raises(AssertionError, match="^" + re.escape(rejection) + r"(?:\n|$)"):
        validate(inventory, page, analysis)


def test_dynamic_writer_fails_closed(analysis):
    changed = copy.deepcopy(analysis)
    changed["Calls"].append(dict(Source="semantic_prometheus.go", Function="writeSemanticMetrics", Method="w.writeGaugeSample", Args=["newName", "value", "labels"]))
    with pytest.raises((AssertionError, ValueError)):
        expected_families(changed)


@pytest.mark.parametrize(("renderer", "condition", "body", "rejection"), [
    (HOST_DISPATCHER, "rollout != nil", "writeRolloutMetrics(writer, rollout())",
     "helianthus_payload_aa_auto_syn_absorbed_total: wrong source_guards"),
    (HOST_DISPATCHER, "semantic != nil", "writeSemanticMetrics(writer, semantic(now), now)",
     "store renderer call guards changed"),
    (HOST_DISPATCHER, "energyHasData", 'writer.writeHelp("energy_broadcast_selectors",',
     "energy_broadcast_freshness_transitions_total: wrong source_guards"),
])
def test_removing_emission_guard_fails_inventory(inspect_go, engine, tmp_path, renderer, condition, body, rejection):
    path = renderer[0]
    source = (ROOT / path).read_text()
    guarded = f"if {condition} {{\n\t\t{body}"
    assert source.count(guarded) == 1
    # Keep a Go block and all writer calls, but remove the condition selecting them.
    mutated = tmp_path / Path(path).name
    mutated.write_text(source.replace(guarded, f"{{\n\t\t{body}"))
    changed = inspect_go(SOURCES + list(engine), {**engine, path: mutated})
    inventory = json.loads((ROOT / "docs/metrics-inventory.json").read_text())
    with pytest.raises(AssertionError, match=re.escape(rejection) + r"(?:\n|$)"):
        validate(inventory, (ROOT / PAGE).read_text(), changed)


@pytest.mark.parametrize(("function", "method", "rejection"), [
    ("BusMetrics", "f.adapterMetrics", "driver metrics read no longer composes both texts"),
    ("adapterMetrics", "w.writeTransactionFamilies", "driver adapter writers and composed calls differ"),
    ("adapterMetrics", "w.writeArbitrationHold", "driver adapter writers and composed calls differ"),
    ("adapterMetrics", "w.writeBusAccessFamilies", "driver adapter writers and composed calls differ"),
    ("writeArbitrationHold", "w.sample", "driver family without its sample"),
])
def test_adapter_families_require_the_driver_composition(analysis, function, method, rejection):
    changed = copy.deepcopy(analysis)
    changed["Calls"] = [c for c in changed["Calls"] if not (
        c["Source"].startswith(ADAPTER_PREFIX) and (c["Function"], c["Method"]) == (function, method))]
    assert len(changed["Calls"]) < len(analysis["Calls"])
    with pytest.raises(AssertionError, match="^" + re.escape(rejection)):
        adapter_families(changed)


# Restrict the graph to metrics composition and output operations. Data
# preparation, validation, sorting and unrelated HTTP routes are not exposition.
OUTPUT_ROOTS = {"RenderPrometheus", "writeTransportRuntimeMetrics", "writeBaudObservationMetrics", "writeSemanticMetrics", "renderSemanticFact", "Render", "text", "writeSample", "writeGaugeSample", "writeCounterSample", "writeType", "writeHelp", "newGatewayMetricsHandler", "MetricsHandler", "startHTTPServer", "newHTTPControlPlaneProviders", "registerHTTPControlPlaneCoreRoutes", "RenderSemanticPrometheus", "sections"}
OUTPUT_ROOTS |= SHARED_WRITER_SOURCES.keys()
COMPOSITION_CALLS = {
    "newHTTPControlPlaneProviders", "newGatewayMetricsHandler", "newGatewaySemanticMetrics", "gatewaySemanticMetricRegistry",
    "store.MetricsHandler", "store.RenderPrometheus", "transport.ServeHTTP",
    "semantic.text", "semantic.sections", "surface.declarations.transportMetrics", "semanticmetrics.Render",
    "newPrometheusWriter", "writeSemanticMetrics", "renderSemanticFact",
    "writeTransportRuntimeMetrics", "writeBaudObservationMetrics", "emit",
    "store.owned.source.BusMetrics",
} | SHARED_WRITER_SOURCES.keys()
OUTPUT_RECEIVERS = {"writer", "w", "writer.buffer", "buffer", "availability", "samples", "values"}
OUTPUT_METHODS = {"writeHelp", "writeType", "writeSample", "writeGaugeSample", "writeCounterSample", "Write", "WriteString", "WriteByte", "String"}


def is_metrics_call(call):
    method, args = call["Method"], call["Args"]
    if method in COMPOSITION_CALLS:
        return True
    if method == "mux.Handle":
        return args == ["plan.metricsPath", "metricsHandler"]
    if method == "io.WriteString":
        return args[0] == "w"
    if method == "fmt.Fprintf":
        return args[0] in {"writer.buffer", "&availability", "&samples", "&values"}
    receiver, _, name = method.rpartition(".")
    return receiver in OUTPUT_RECEIVERS and name in OUTPUT_METHODS


def renderer_calls(analysis):
    result = {}
    for call in analysis["Calls"]:
        if call["Source"] in SOURCES and call["Function"] in OUTPUT_ROOTS and is_metrics_call(call):
            key = call["Source"] + ":" + call["Function"]
            result.setdefault(key, set()).add(call["Method"])
    return {key: sorted(value) for key, value in sorted(result.items())}


def test_finite_format_renderers_and_route_composition(analysis):
    calls = analysis["Calls"]
    formats = [(c["Source"], c["Function"], c["Args"]) for c in calls if c["Method"] == "fmt.Fprintf" and c["Source"] == "internal/semanticmetrics/metrics.go"]
    expected = [
        ["&availability", json.dumps("# HELP %s Whether a configured semantic field is current, admitted, qualified, valid and fresh (0 or 1).\n# TYPE %s gauge\n"), "availabilityName", "availabilityName"],
        ["&samples", json.dumps('%s{slot="%d"%s} %s\n'), "m.name", "b.Slot", "unitLabel", "strconv.FormatFloat(value, 'g', -1, 64)"],
        ["&availability", json.dumps('%s{domain="%s",field="%s",slot="%d"} %d\n'), "availabilityName", "b.Domain", "m.field", "b.Slot", "available"],
        ["&values", json.dumps("# HELP %s %s\n# TYPE %s gauge\n%s"), "m.name", "m.help", "m.name", "samples.String()"],
    ]
    assert formats == [("internal/semanticmetrics/metrics.go", "Render", args) for args in expected]
    # Follow the entry point and both appended renderers. No expvar forwarding
    # is composed here; the distinct debug route uses expvar.Handler.
    evidence = {
        "cmd/gateway/gateway_http_server.go": [
            "providers, err := newHTTPControlPlaneProviders(",
            "sharedSemanticProvider := providers.sharedSemanticProvider",
            "mcpServer, semanticMetrics := providers.mcpServer, providers.semanticMetrics",
            "newGatewayMetricsHandler(busObservability, semanticMetrics)",
        ],
        "cmd/gateway/gateway_http_providers.go": [
            "newGatewaySemanticMetrics(sharedSemanticProvider, gatewaySemanticMetricRegistry(stateDir))",
            "sharedSemanticProvider: sharedSemanticProvider,",
            "semanticMetrics:        semanticMetrics,",
        ],
        "cmd/gateway/semantic_metrics_runtime.go": ["transport := store.MetricsHandler()", "transport.ServeHTTP(w, r)", "semanticmetrics.Render(view, registry)", "semantic.sections(r.Context())", "extra = surface.declarations.transportMetrics()", "extra = slots + cut + native + extra", "return semanticmetrics.Registry{}"],
        "cmd/gateway/gateway_http_control_plane.go": ['mux.Handle("/debug/vars", expvar.Handler())', "mux.Handle(plan.metricsPath, metricsHandler)", "if hasBusObservability {"],
        HOST_DISPATCHER[0]: [
            "rollout := store.v8RolloutProvider",
            "engine, err := store.owned.source.BusMetrics(store.owned.key)",
            'if err != nil {\n\t\tengine = ""', "buffer.WriteString(engine)",
            "refreshEnergy(now, passiveState)",
            'energyHasData := readExpvarNamedMapInt("semantic_energy_merges_total", "broadcast") > 0',
        ],
        "runtime_transport_metrics.go": ["writeBaudObservationMetrics(writer, ebusConfigured)"],
        "baud_observation_metrics.go": ["if !ebusConfigured {\n\t\treturn"],
        "internal/semanticmetrics/metrics.go": ['const availabilityName = "helianthus_semantic_field_available"', "for _, m := range metrics {", "if samples.Len() > 0 {"],
        "cmd/gateway/gateway_host_assembly.go": ["interface{ TransportMetrics() string }", "text.WriteString(source.TransportMetrics())"],
        "semantic_prometheus_text.go": ["writeSemanticMetrics(newPrometheusWriter(&buffer), domains, now)"],
    }
    for path, snippets in evidence.items():
        source = (ROOT / path).read_text()
        for snippet in snippets:
            assert snippet in source, f"retrace composition: {path}: {snippet}"


def test_renderer_snapshot_ignores_unrelated_calls(analysis):
    changed = copy.deepcopy(analysis)
    for source, function, method in [
        ("cmd/gateway/gateway_http_server.go", "startHTTPServer", "configurePortal"),
        ("internal/semanticmetrics/metrics.go", "Render", "validateBinding"),
        ("internal/semanticmetrics/metrics.go", "Render", "sort.SliceStable"),
    ]:
        changed["Calls"].append(dict(Source=source, Function=function, Method=method, Args=[], Guards=[]))
    changed["Calls"].append(dict(Source="cmd/gateway/gateway_http_control_plane.go", Function="registerHTTPControlPlaneCoreRoutes", Method="mux.Handle", Args=['"/unrelated"', "otherHandler"], Guards=[]))
    assert renderer_calls(changed) == renderer_calls(analysis)
    changed["Calls"] = [c for c in changed["Calls"] if c["Method"] != "semanticmetrics.Render"]
    assert renderer_calls(changed) != renderer_calls(analysis)


@pytest.mark.parametrize(("source", "function", "method"), [
    ("cmd/gateway/gateway_http_server.go", "startHTTPServer", "newHTTPControlPlaneProviders"),
    ("cmd/gateway/gateway_http_providers.go", "newHTTPControlPlaneProviders", "newGatewaySemanticMetrics"),
    ("cmd/gateway/gateway_http_providers.go", "newHTTPControlPlaneProviders", "gatewaySemanticMetricRegistry"),
    (*HOST_DISPATCHER, "store.owned.source.BusMetrics"),
    (*HOST_DISPATCHER, "buffer.WriteString"),
    (*HOST_DISPATCHER, "writeEnergyBroadcastMetrics"),
    ("prometheus_writer.go", "writeCounterSample", "writer.writeSample"),
    ("prometheus_writer.go", "writeGaugeSample", "writer.writeSample"),
])
def test_renderer_snapshot_requires_composition(analysis, source, function, method):
    changed = copy.deepcopy(analysis)
    changed["Calls"] = [c for c in changed["Calls"] if
                        (c["Source"], c["Function"], c["Method"]) != (source, function, method)]
    assert renderer_calls(changed) != renderer_calls(analysis)
