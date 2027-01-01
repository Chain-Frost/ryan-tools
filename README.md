# Ryan Tools

Ryan Tools is a Python toolkit for flood modelling and hydrology. Use it to prepare design storms,
run TUFLOW batches, compare culvert performance and turn model results into maps and Excel reports.

[Install on Windows](#install-on-windows) · [Summarise model runs](#summarise-tuflow-runs) ·
[Python examples](docs/WORKFLOW_EXAMPLES.md) · [All guides](docs/README.md)

## Choose a workflow

| I want to… | Start here |
| --- | --- |
| Set up a TUFLOW project or run a batch | [Project initialiser](docs/work/tuflow-initialiser/README.md) · [Simulation runner](ryan-scripts/TUFLOW-python/README.md#simulation-runner-inputs-and-launch-settings) |
| Compare peaks, critical durations or road closures | [TUFLOW reports](ryan-scripts/TUFLOW-python/README.md) · [Result types and processors](ryan_library/processors/tuflow/README.md) |
| Combine culvert results across simulations | [Culvert maximums example](docs/WORKFLOW_EXAMPLES.md#run-a-ready-made-tuflow-workflow) |
| Estimate regional flows or prepare rainfall inputs | [WA regional methods](docs/REGIONAL_HYDROLOGY.md) · [Experimental nested design storms](ryan-scripts/README.md#nested-frequency-rainfall-storms) |
| Map flood extents or convert terrain, LiDAR and CAD files | [GDAL scripts](ryan-scripts/gdal-python/README.md) · [Supported formats](docs/WORKFLOW_EXAMPLES.md#supported-file-converters-and-formats) |
| Read RORB hydrographs or 12D culvert exports | [Python examples](docs/WORKFLOW_EXAMPLES.md#use-other-library-helpers) |
| Connect an AI assistant | [MCP setup](docs/MCP_SETUP.md) · [Agent guide](ryan_library/resources/mcp/start.md) |

## Find a script or calculation

From a Python environment without a checkout, install the applications needed for the task.
For MCP discovery across Ryan Tools, PMP and FFA, run

```console
python -m pip install "ryan-tools[mcp]" pmp-toolkit ffa-toolkit
ryan-tools guide
ryan-tools packages --json
```

| Command | What it lists |
| --- | --- |
| `ryan-scripts list` | Reviewed scripts shipped for copying, including Word, file inventories and archives. Browse with `ryan-scripts list --categories`, filter with `ryan-scripts list --category file-management` or search paths with `ryan-scripts list archive`. |
| `ryan-tools list` | Curated CLI workflows visible under the active profile, with separate help and prerequisite checks. |
| `ryan-tools capabilities "size a culvert"` | Installed calculation contracts and worked examples. |
| `ryan-tools api search parse_catg` | Indexed Python exports, including APIs without a worked example. |

The [source script directory](https://github.com/Chain-Frost/ryan-tools/tree/main/ryan-scripts)
also contains project-specific and historical utilities. Inspect each script before use.
The Windows setup below covers additional GIS dependencies and the repository reader.

## Install on Windows

Use Python 3.11–3.15. [Download and extract the repository](https://github.com/Chain-Frost/ryan-tools/archive/refs/heads/main.zip)
or clone it with Git. Open PowerShell in the folder containing [install-ryan-tools.bat](install-ryan-tools.bat).

```powershell
.\install-ryan-tools.bat
ryan-tools guide
```

The installer uses the latest published Ryan Tools release from PyPI, even when run from a source checkout.
It installs the GIS dependencies, approved PyTUFLOW build and MCP tools. If it detects Codex, it can update
the MCP configuration and backs up changes. Install QGIS and its desktop MCP plugin separately if needed.

**Using pip directly?** `python -m pip install ryan-tools` installs the Python package and all five
specialist libraries. It skips the Windows GIS setup and the repository's PyTUFLOW wheel.
If upgrading from `ryan_functions`, [follow the migration steps first](docs/ENVIRONMENTS.md#distribution-migration).

## Summarise TUFLOW runs

Open PowerShell in a project folder containing completed TUFLOW logs. Copy the installed script
into that folder and run it with the same Python installation you used above.

```powershell
ryan-scripts copy TUFLOW-python/log_processing/create_log_summary_report.py .
python .\create_log_summary_report.py --no-pause
```

The script searches its folder and subfolders for `.tlf` files. Look for a timestamped workbook ending
with `_ModellingLog.xlsx` and open the **Log Summary** sheet. If no runs completed, there is no workbook.
If a log fails to parse, the workbook may contain only the completed runs. Check the console for failures.

Use `ryan-scripts list` to find another script. Add `--dry-run` to the copy command to preview its
destination. You can [edit the settings in your copy](ryan-scripts/README.md) or use command-line options.

## Preview a TUFLOW batch

From the project folder, substitute your TCF path, events and scenarios. This example previews four
combinations across GPUs 0 and 1 and prints a compact JSON summary without starting the solver.

```powershell
tuflow-runner --tcf "runs/Model_~e1~_~s1~.tcf" --e1 Q20 Q100 --s1 EXG DES --gpu 0 1 --dry-run --compact --json
```

Check the planned runs against the [simulation runner settings](ryan-scripts/TUFLOW-python/README.md#simulation-runner-inputs-and-launch-settings)
before launching a batch.

## Python packages

Use `ryan_library` for [complete workflows](docs/WORKFLOW_EXAMPLES.md) and [notebook examples](examples/README.md).
For a smaller installation, choose a library below and install the extras your calculation needs.

| Package | Main responsibilities |
| --- | --- |
| [ryan-core](https://github.com/Chain-Frost/ryan-core) | Shared units, validation, ensemble statistics and file utilities |
| [ryan-hydrology](https://github.com/Chain-Frost/ryan-hydrology) | Rainfall, regional methods, storm generation and closure calculations |
| [ryan-crossings](https://github.com/Chain-Frost/ryan-crossings) | Culvert and floodway assessment, solver adapters and uncertainty |
| [ryan-spatial](https://github.com/Chain-Frost/ryan-spatial) | GDAL raster and vector operations, terrain and QGIS projects |
| [ryan-tuflow](https://github.com/Chain-Frost/ryan-tuflow) | Model inputs, result processors, caches and TUFLOW-specific raster operations |

Find documented Python exports with `ryan-tools api search "critical depth"`.
Use `ryan-tools api describe NAME` with a returned dotted name for its signature and documentation.
Search installed Python calculations with `ryan-tools capabilities "rainfall depth" --json`.
Run `ryan-tools packages --json` to see catalogue coverage and `ryan-tools guide rainfall.read_bom_ifd_csv`
for the offline example. See the [agent guide](ryan_library/resources/mcp/start.md) for CLI and MCP usage.

Search `PMP`, `RORB`, `CATG` or `FFA` to find [application examples](docs/MCP_SETUP.md#engineering-applications).
Direct examples require a wheel from the owning project that includes its catalogue.

## Related engineering software

| Task | Software | Installation |
| --- | --- | --- |
| Fit at-site flood frequency models to annual maxima | [FFA Toolkit](https://github.com/Chain-Frost/ffa-toolkit) | Separate alpha package. Run `python -m pip install --pre ffa-toolkit`, then `ffa examples`. |
| Assess probable maximum precipitation | [PMP Toolkit](https://github.com/Chain-Frost/pmp-toolkit) | Install the [verified release wheel](https://github.com/Chain-Frost/pmp-toolkit/releases/latest) separately and obtain the data below. |
| Use prepared PMP, GSAM and WA design rainfall data | [Hydrology Datapack](https://github.com/Chain-Frost/hydrology-datapack) | Download the [complete release ZIP](https://github.com/Chain-Frost/hydrology-datapack/releases/latest) separately. |
| Build RORB catchments and simulate runoff | [PyRomb](https://github.com/Chain-Frost/pyromb) and [PyRORB](https://github.com/Chain-Frost/pyrorb) | Install PyRomb separately. PyRORB comes with Ryan Tools. Check engine coverage before simulation. |
| Calculate culvert performance or automate HY-8 | [Ryan Culverts](https://github.com/Chain-Frost/ryan-culverts) and [Run HY-8](https://github.com/Chain-Frost/run-hy8) | Both Python packages are included. Native runs require a separate Windows HY-8 installation. |

See [regional and at-site comparisons](docs/WORKFLOW_EXAMPLES.md#regional-flows-and-rainfall-data)
for AEP conventions and rainfall data verification.

## Development

Start with the [development guide](docs/DEVELOPMENT_GUIDE.md) and [editable installation](docs/ENVIRONMENTS.md#install-for-repository-development).
Use the [compatibility map](repo-scripts/migration/compatibility-map.tsv) to find the repository that owns a module.
For builds and tests, [initialise only the required submodules](docs/ENVIRONMENTS.md#test-and-fixture-environment).
Avoid recursive checkout. The `unsorted` submodule is excluded from automation.

## License

This project is licensed under the [Sustainable Use License v1.0](LICENSE) (`SUL-1.0`).

The software may be used and modified for personal, non-commercial and internal business purposes, including
commercial professional and consulting work where the software itself is not provided as a commercial product or
service. Commercial distribution, incorporation into software supplied commercially to third parties, or provision of
the software or its functionality as a paid hosted service, SaaS or API is not permitted under the licence.
