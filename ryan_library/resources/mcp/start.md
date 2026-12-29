# Ryan Tools agent guide

Start with the task and the installed version. Discovery is read-only.

1. Call `check_repo_health()` once per environment. Record the version, profile and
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

## Without MCP resources

Run `ryan-tools guide engineering` for the same worked-example index. Use
`ryan-tools search crop --domain gdal --json` and then
`ryan-tools describe clip_rasters_to_polygon --json`. These commands inspect
the local catalogue without opening model files. Use the
[setup guide](https://github.com/Chain-Frost/ryan-tools/blob/main/docs/MCP_SETUP.md)
for profiles and installation. Online guides track main and may describe later releases.
