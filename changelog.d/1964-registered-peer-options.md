## Test registered eeBUS options and host planning

Exercise the registered eeBUS factory with synthetic add-on arguments in the
default and `nomatter` builds. Cover default and explicit discovery, subnet and
allowlist normalization, enabled and disabled plans, and rejection of legacy
credential paths and active options on a disabled instance. Verify that the
Gateway owns the operator socket flag. The regression runs without starting a
driver or opening a listener.
