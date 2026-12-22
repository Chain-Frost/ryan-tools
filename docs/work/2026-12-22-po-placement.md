# Coarse-model flow PO placement

| Field | Value |
| --- | --- |
| Status | In review, synthetic software qualification only |
| Owner | Unassigned |
| Created and updated | 2026-12-22 |
| Next review | 2026-12-29 |
| Delivery | Trial branch `trial/imp99-coarse-po-20261222` from `0f25b78c` for [IMP #99](https://github.com/phantom-branch/improvement-opportunities/issues/99) and [initialiser #312](https://github.com/Chain-Frost/ryan-tools/issues/312) |
| Next action | Review hosted checks and reconcile with any independent local WP1 evidence before promotion. Obtain permission and project inputs for WP4 separately. |

## Reader and workflow evidence

Follow the [operator guide](../TUFLOW_PO_PLACEMENT.md). The repository-only wrapper is experimental and
outside MCP discovery. There are no changes to model files, dependencies, CI or the initialiser. The
input must explicitly select points or short site polygons, one native time, the reporting width via
a site polygon, the projected CRS, SI conventions and hydraulic criteria. There are no project defaults.

Linux Python 3.12.16 with h5py 3.16.0, PyVista 0.49.3, VTK 9.7.3 and Fiona 1.10.1 exercised the actual
mesh backend on synthetic data. Ruff, strict Pyright and the script inventory check passed. With the
[pinned fork](../../repo-scripts/pytuflow-requirement.txt), 32 tests passed including nine reader/workflow
checks and a separate 360-angle bank-order sweep at MGA-scale coordinates. The same nine reader checks
passed independently with upstream PyTuflow 1.4.1. Ordinary CI may skip mesh checks without PyVista.

| Distribution | Wheel SHA-256 |
| --- | --- |
| Pinned fork 1.3.1 | `faa1fd2fb4a7ce6903a668852e76b1383764f9fc529c7239426ca24820401726` |
| Upstream 1.4.1 | `accba4ca1535ac44bc79db3203d86297ba73821b635142ecfda1d2727b8c81c2` |

The rotated two-face fixture checks coincident depth, signed components, inactive faces, malformed
coverage, physical zero, out-of-domain points and missing values. The actual XMDF index includes a
601 s observation where the reconstructed list reports 600 s. Require exact membership in each
dataset's own point-series index before evaluating the surface. A separate NetCDF probe on both
versions returned 600 s for the 601 s endpoint even through the point-series API. Leave that driver
unsupported. Same-sized foreign meshes, undocumented finite sentinels, units and project CRS cannot
be established solely from this adapter. Confirm those from the source model. Full-surface checks
can be memory intensive on large runs.

The GIS tests cover duplicate identities, prior and retired labels, labels above 999, multiple layers,
read-back, source preservation, reprojected points and output collision. A trial using the verification
wheel and a copied wrapper against a separate 9 × 9 mesh gave DEMO_001 from (500020, 7000045) to
(500070, 7000045), with unit flow (0, 2) m²/s. Reproduce that optional project using
[the generator in #507](https://github.com/Chain-Frost/ryan-tools/pull/507) and `--config demo/placement.toml`.
The self-contained tests do not depend on that PR.

## WP4 handoff when project evidence is available

Use the reviewed PR head. Record its exact SHA and verify the matching installed package, Windows build,
PyTuflow wheel, GDAL, QGIS and solver versions. Work only in a new approved scratch copy. Do not rerun
the synthetic qualification unless the reader changes. Coordinate independent work previously reserved
on `feat/coarse-flow-po-lines-imp99` before committing. Leave the original model and its results intact.

1. Obtain matched coarse XMDF and 2DM files, bank/site polygons, known manual lines, project CRS,
   time, vector convention and a register of existing PO labels. Agree on angular, endpoint and flux
   tolerances with the modelling lead before inspecting results. Record cell sizes and SGS settings.
2. Use the documented preview then write to a new directory. Inspect accepted, review and rejected
   sites, wet support, flow directions, possible bypass and 1D interactions in QGIS. Compare with the
   manual lines. Verify that label identity survives a rerun using the register.
3. Only with explicit separate authorisation, include the exported reference in a disposable native
   model. Check cell-side selection, downstream sign, actual reversals, PO and POMM labels and
   discharge against matched references. Preserve failures and agreed limits. Never convert signed
   flow to its absolute value to force a pass.
4. Record de-identified results and remaining limitations on the destination PR and IMP #99. Preserve
   private model files locally. Commit scoped corrections with focused regression tests to the same
   PR branch, push once checked, report the final SHA and CI results. Leave unverified gates open.
