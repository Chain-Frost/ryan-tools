# Legacy import compatibility

Run these commands from the consumer checkout with Python 3.11 or later.

```console
python repo-scripts/migration/generate_compatibility.py --check
python repo-scripts/migration/generate_compatibility.py --write
```

The check is read-only. It exits with status 1 for a missing file, a mismatch, or
an undeclared stub under `ryan_library`. Use `--write` after an intentional change
and review the forwarding code, stubs and [public API manifest](public-api.tsv)
together. The generator reads source using Python's AST and requires no domain
dependencies. It expects sibling `core`, `crossings`, `hydrology`, `spatial` and
`tuflow` checkouts containing their `src` packages. Use `--consumer-root` and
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
existing type-only exclusion for SciPy's `binary_dilation`. Runtime access
through the shared module remains available. Check the actual installed imports
in a suitable dependency environment when changing a forwarding policy.

## Windows import smoke

Run `python repo-scripts/check_compatibility_imports.py --expected-root <site-packages>`
from an environment containing the installed consumer and its five sibling wheels.
The legacy entry file must exist in the requested root before forwarding. After
import, path utilities must share the exact Core object and its physical file
under that same root. The source-checkout test uses the installed Core distribution
for the owner path. An isolated CI target must stage Core alongside the consumer.

## Installing the consumer

Use a clean environment with the native GIS dependencies and approved PyTUFLOW wheel described
in the [environment guide](../../docs/ENVIRONMENTS.md). Run these commands from the repository root.

```console
python -m pip install -e ".[mcp]"
python -m pip check
```

The [CI action](../../.github/actions/migration-wheels/action.yml) downloads the exact PyPI releases
in [released-wheels.txt](released-wheels.txt), checks their SHA-256 digests and extracts the Python
sources for the compatibility check. Keep those pins in sync with the consumer dependencies and
[isolated smoke requirements](smoke-siblings.txt). Use the [routing register](ROUTING.md) for
changes that belong in a specialist package.
