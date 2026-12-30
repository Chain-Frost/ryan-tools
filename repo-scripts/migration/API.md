# Legacy import compatibility

The [map](compatibility-map.tsv) routes 197 legacy paths to specialist implementations after the HY-8
bridge migration. Existing callers may continue using those imports. Change the implementation and its tests
at the owner first. Test a compatible wheel in Ryan Tools before switching the released dependency.

## Installed engineering inventory

Use a fresh virtual environment for each route. Run these commands from the checkout
with the selected environment active. The [Windows checks](../../.github/workflows/engineering-exchange.yml)
run the probes from a temporary directory and upload the two JSON reports.

For the published package and index-resolved reader, run

```console
python -m pip install ryan-tools
python -m pip check
python -E -s repo-scripts/migration/check_ecosystem.py pip
```

For a checkout wheel and the repository reader, initialise only `qgis-resources`,
run `python repo-scripts/build_library.py --no-bump` and install the resulting wheel
with `-r repo-scripts/pytuflow-requirement.txt` in the same pip command. Then run

```console
python repo-scripts/vendor_pytuflow_wheel.py --installed
python -m pip check
python -E -s repo-scripts/migration/check_ecosystem.py repository
```

Compare installed versions and engineering requirements, including optional extras and
markers. A null distribution is an absent optional integration. Forwarder counts refer
to the checkout map. The probes read a synthetic TCF and verify the forwarded compatibility
module. Batch validation is mandatory for the repository wheel. The index reader can omit
that extension, as PyTUFLOW 1.4.1 does. A present but broken extension fails either route.

When the API is available, the installed runner checks two synthetic scenarios with
`--preflight-only`. Both must pass before the EXG inflow header is deliberately changed.
The same command file must then exit with status 1 and report only the second run's
CSV header error. The inventory records both exit codes and the blocking findings.
A null `preflight` means that the reader has no batch API. Compare this evidence only
between capable readers. Keep the approved build until the public distribution passes
the [reader qualification](https://github.com/Chain-Frost/ryan-tools/issues/621).

The workflow also runs the [engineering examples](../../examples/README.md#engineering-examples)
for terrain, critical duration, IFD rainfall and crossing hydraulics, plus all five installed
consumer probes. After recording the standard
pip inventory, it adds the optional FFA Toolkit and checks the regional comparison. These
checks do not qualify native GIS or HY-8, QGIS plugins or separately distributed datasets.

## Updating a forwarding contract

Use Python 3.11 or later. The default source layout places the consumer beside directories named
`core`, `crossings`, `hydrology`, `spatial` and `tuflow` containing the matching owner checkouts.
For clones named `ryan-<name>`, use an explicit source directory with these short names, as the
[CI action](../../.github/actions/migration-wheels/action.yml) does for extracted wheels.
Run from the consumer root. Check for drift first and use the write command only for an intentional update.

```console
python repo-scripts/migration/generate_compatibility.py --check
python repo-scripts/migration/generate_compatibility.py --write
```

Before publishing a specialist, check just that package from the consumer checkout.
For example, run this against the candidate Core source or the same directory extracted
from its wheel.

```console
python repo-scripts/migration/generate_compatibility.py --owner-root ../ryan-core/src/ryan_core
```

This reads only the mapped source files for that package, checks their forwarders,
stubs and manifest rows, and refuses partial writes. Use private aliases such as
`from typing import Self as _Self` for helpers that should stay private. Review changes
to public imports, functions, explicit aliases and literal `__all__` declarations before
regenerating. A source-only change to a private alias needs no consumer update.
The shared specialist runtime action reports drift on Windows 3.11 against the consumer
revision selected by the caller. The report is advisory. The full consumer check
continues to enforce compatibility against all five released wheels.

The check is read-only. It exits with status 1 for a missing file, a mismatch, or
an undeclared stub under `ryan_library`. Use `--write` after an intentional change
and review the forwarding code, stubs and [public API manifest](public-api.tsv)
together. The generator reads source using Python's AST and requires no domain
dependencies. Use `--consumer-root` and
`--sources-root` to point at checkouts in another location.

The [compatibility map](compatibility-map.tsv) declares each generated
`ryan_library` module, its destination and its forwarding policy. Module
forwarders share the exact destination module object, so attribute patching and
state changes are visible through either import. The catchment characterisation
initializer explicitly re-exports the destination names and keeps the legacy
package search path so legacy child modules can still resolve.

The manifest records the explicit typed re-exports and any literal destination
`__all__` in its original order. A dash means the source has no explicit
`__all__`. Typed re-exports cover direct public module-scope declarations and
imports, including the existing incidental bindings. The map retains the
existing type-only exclusion for SciPy's `binary_dilation`. Plain exclusions must resolve.
A qualified exclusion such as `_raster_values.valid_float64_values` matches only an unaliased
relative import from that private module. This keeps the incidental helper in Ryan Spatial
26.12.30.54 out of the legacy typing surface across releases. Explicit aliases, local definitions
and literal `__all__` declarations still undergo review. Runtime access
through the shared module remains available. Check the actual installed imports
in a suitable dependency environment when changing a forwarding policy.

## Windows import smoke

Run `python repo-scripts/check_compatibility_imports.py --expected-root <site-packages>`
from an environment containing the installed consumer and its five sibling wheels.
The legacy entry file must exist in the requested root before forwarding. After
import, path utilities must share the exact Core object and its physical file
under that same root. The source-checkout test uses the installed Core distribution
for the owner path. The focused path check needs Core. The full consumer smoke target stages all five packages.

## Installing the consumer

Use a clean environment with the native GIS dependencies and approved PyTUFLOW wheel described
in the [environment guide](../../docs/ENVIRONMENTS.md). Run these commands from the repository root.

```console
python -m pip install -e ".[mcp]"
python -m pip check
```

The [CI action](../../.github/actions/migration-wheels/action.yml) resolves the latest available
specialist wheels meeting the [minimum requirements](smoke-siblings.txt) and checks the generated
imports against their sources. In Python CI, preflight resolves the five wheels once.
Type, cache, runtime and package jobs retrieve that run's artifact and recheck it.
A retry of a failed downstream job uses the same files. A new run resolves afresh.
Standalone callers without a snapshot keep their own resolution step. Keep the minimums aligned with `pyproject.toml`. Record the resolved
filenames and SHA-256 digests in CI. The [reviewed checksums](released-wheels.txt) provide an
additional check when those exact files are selected. New releases use PyPI integrity checks and
must pass compatibility tests. Use the [routing register](ROUTING.md) for
changes that belong in a specialist package.

## Test a specialist candidate before release

The specialist Windows 3.11 runtime job runs its full installed tests and dependency checks first.
It then installs the current published Ryan Tools wheel with `--no-deps` so pip cannot replace the
candidate with an older release. Run the probe in that disposable environment, for example in Bash
from the Core checkout with a sibling Ryan Tools checkout.

```bash
python -m pip install --only-binary=:all: --no-deps ryan-tools
python -I ../ryan-tools/repo-scripts/migration/check_candidate.py ryan-core dist/ryan_core-*.whl
```

The probe compares the installed archive digest with the CI artifact, verifies legacy module identity
and installation paths, and checks deterministic results through every selected legacy import.
The cases cover unit conversion and weighted ensemble selection in Core, roadway closure timing and
ARR1987 factor interpolation in Hydrology, riprap sizing and culvert limits in Crossings, QGZ source
resolution and LAZ conversion in Spatial, and result metadata and command plans in TUFLOW. The
fixtures use temporary files and do not require a model executable, a QGIS session, or project data.

A mismatch blocks the specialist runtime job and identifies the failed legacy module or provenance
check. The success output records the installed consumer version and candidate digest. This focused
check supplements the full consumer tests against independently released distributions. PR wheels
use development metadata, so this check intentionally tests the API separately from version resolution.
