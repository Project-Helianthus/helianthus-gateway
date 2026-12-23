import importlib.util
import json
from pathlib import Path
import shutil
import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('naming_contract', ROOT / 'scripts/check_naming_contract.py')
naming = importlib.util.module_from_spec(spec)
spec.loader.exec_module(naming)


def test_current_contract():
    naming.check(ROOT)


INPUTS = ('docs/architecture/naming-inventory.json', 'graphql/mutations.go', 'mcp/server_tools.go', 'mcp/server.go',
          'portal/web/src/app.js')
SETTER = 'circuit_heating_curve_factor'
DECLARATION = ('var fixtureSpecs = map[string]fixtureSpec{\n'
               '\t"circuit_heating_curve_factor": {group: 0x02, addr: 0x000F, '
               'valueType: configValueFloat32, min: 0.1, max: 4.0},\n}\n')


@pytest.fixture
def tree(tmp_path):
    for relative in INPUTS:
        dest = tmp_path / relative
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / relative, dest)
    shutil.copytree(ROOT / 'portal/static/assets', tmp_path / 'portal/static/assets')
    return tmp_path


def make_ready(tree):
    """Give one setter row a declaration, so that its binding can be varied."""
    path = tree / INPUTS[0]
    inventory = json.loads(path.read_text())
    rows = [row for row in inventory['bounded_declarations'] if row['kind'] == 'setter' and row['target'] == SETTER]
    assert len(rows) == 1
    rows[0].update(status='ready', source_file='graphql/fixture_specs.go')
    path.write_text(json.dumps(inventory))
    source = tree / 'graphql/fixture_specs.go'
    source.write_text(DECLARATION)
    return source


@pytest.mark.parametrize('old,new', [
    ('group: 0x02, addr: 0x000F', 'group: 0x03, addr: 0x000F'),
    ('addr: 0x000F', 'addr: 0x0011'),
    ('valueType: configValueFloat32, min: 0.1', 'valueType: configValueUint16, min: 0.1'),
    ('min: 0.1', 'min: 0.2'),
    ('max: 4.0', 'max: 5.0'),
    ('"circuit_heating_curve_factor":', '"heatingCurve":'),
])
def test_each_setter_axis_fails_closed(tree, old, new):
    source = make_ready(tree)
    naming.check(tree)
    assert DECLARATION.count(old) == 1
    source.write_text(DECLARATION.replace(old, new))
    with pytest.raises(ValueError, match='setter binding'):
        naming.check(tree)


def test_every_removed_setter_stays_removed(tree):
    naming.check(tree)
    inventory = json.loads((tree / INPUTS[0]).read_text())
    removed = {name for row in inventory['bounded_declarations']
               if row['kind'] == 'setter' and row['status'] == 'removed'
               for name in (row['current_name'], row['target']) if name}
    assert len(removed) == 18
    source = tree / 'graphql/mutations.go'
    text = source.read_text()
    for name in removed:
        source.write_text(text + '\nvar fixture = map[string]int{"' + name + '": 1}\n')
        with pytest.raises(ValueError, match='removed setter declared: ' + name):
            naming.check(tree)
