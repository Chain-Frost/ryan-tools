# Ryan Tools agent guide

Start with the task and the installed version. Discovery is read-only.

1. Use MCP `check_repo_health()` or run `ryan-tools health --json` once per environment. Record the version, profile and
   active script source. A checkout can override installed scripts. Availability
   only confirms an entry point. Check binaries and licences separately.
2. For an unfamiliar task, call `list_workflows(overview=True)`. Otherwise search
   directly, for example `list_workflows(domain="gdal", query="crop")`.
   Follow `next_offset` for more matches. Avoid loading the entire catalogue by default.
3. Call `get_workflow(workflow_id="clip_rasters_to_polygon")` for the selected ID.
   Review availability, prerequisites, output paths, mutation and approval metadata.
   Inspect the returned help command before preparing a run. Keep the active profile.
4. For engineering examples, read `ryan-tools://guidance/engineering`. TUFLOW and
   RORB inspection details live at `ryan-tools://guidance/tuflow-processors` and
   `ryan-tools://guidance/rorb-readers`. Use bounded result queries before loading
   full data. Report source units, warnings, missing coverage and validation limits.

The discovery server returns command arguments. Any execution is separate. Use
a fresh output directory and review a dry run where available. A successful process
exit does not establish that an engineering result is fit for its intended use.

## Files, archives and document utilities

Use `ryan-scripts list` in the shell for the separate, copyable script inventory.
Browse with `ryan-scripts list --categories` and narrow the results with
`ryan-scripts list --category file-management archive`.
Filter relative paths with `ryan-scripts list archive`, `ryan-scripts list file inventory`
or `ryan-scripts list word`. Preview a copy with
`ryan-scripts copy file-management-python/file_inventory.py . --dry-run`.
Listing does not grant permission to copy or execute. Some project-specific
and historical source scripts are excluded from the installed wheel.

For GDAL workflows check `external_prerequisites` before invoking help. A missing
`osgeo` binding requires a compatible GIS Python environment. A detected binding
still requires checking native drivers. For an application missing from
`ryan-tools packages --json`, install the requested package in this interpreter.
The complete discovery command is
`python -m pip install "ryan-tools[mcp]" pmp-toolkit ffa-toolkit`.
Install the Hydrology Datapack separately for data-backed calculations.

## Python calculations

Use `list_packages()` to check Ryan Tools, specialist wheels and installed applications.
Search by task with `search_capabilities(query="rainfall depth")`. Follow the ID
with `describe_capability(capability_id=...)`, `describe_result(capability_id=...)`
and `get_example(capability_id=...)`. Follow `next_offset` for more results.
Search for `PMP`, `RORB`, `CATG` or `FFA` to find available application recipes.
Check `missing_packages` and `requires` before running them. Check units,
limits and expected results before adapting an example. Recipes are text and
discovery never executes them. Older wheels or editable installations without
a packaged catalogue may report a warning. This curated index is incomplete.

## Without MCP resources

```console
ryan-tools packages --json
ryan-tools search "critical duration" --json
ryan-tools capabilities "culvert headwater" --json
ryan-tools describe rainfall.read_bom_ifd_csv --json
ryan-tools guide rainfall.read_bom_ifd_csv
```

Check `scope` before using an import. For `recipe`, the inputs and results describe the
whole example and the named callable is one component. For `api`, use the named
callable directly. For an exact signature, inspect the installed callable with
`inspect.signature` in your Python environment after checking its dependencies.

For lower-level Python calls, use `search_api(query="critical depth")` and
`describe_api(name=...)` with an exact name returned by search. CLI equivalents
are `ryan-tools api search "critical depth"` and
`ryan-tools api describe culvert_solver.calculate_critical_depth`. Check `omitted_terms` on a partial match. Static signatures
can omit runtime-generated constructors. See `qualification` on a capability for
the declared evidence and scope. Read each axis separately. `unknown` means no usable
evidence was supplied, `not_supported` marks an explicit limitation and
`not_applicable` explains why a check does not apply. Only `supported` gives
positive evidence within its stated scope. Keep regional review holds in force.
Review `version_warnings` even when no packages are missing.

The Ryan Tools wheel includes cross-package examples. Use
`ryan-tools guide crossing.screen_pipe_sizes` to compare alternatives or
`ryan-tools guide rainfall.datapack_inventory` to inspect a local dataset. Try
`ryan-tools guide tuflow.critical_event_report`, `regional.catchment_flow`,
`frequency.compare_regional` or `rainfall.check_storm_export`. The last two require
separately installed applications for execution. For `rainfall.ifd_to_tuflow` and
`crossing.tuflow_tailwater`, save the returned CSV fixtures beside the script
in a fresh directory. Read the prerequisites first.

Use `guide` with a topic such as `units` to find matching IDs. Searching without
a domain returns script workflows and a separate Python capabilities section.
The latter is independent of script profiles and grants no execution privileges.


Run `ryan-tools guide engineering` for the same worked-example index. Use
`ryan-tools search crop --domain gdal --json` and then
`ryan-tools describe clip_rasters_to_polygon --json`. These commands inspect
the local catalogue without opening model files. Use the
[setup guide](https://github.com/Chain-Frost/ryan-tools/blob/main/docs/MCP_SETUP.md)
for profiles and installation. Online guides track main and may describe later releases.
