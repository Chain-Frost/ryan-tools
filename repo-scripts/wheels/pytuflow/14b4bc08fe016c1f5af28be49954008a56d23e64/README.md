# PyTuflow 1.3.1 with optional mesh support

Built from [fork PR #81](https://github.com/Chain-Frost/PyTuflow/pull/81) at `14b4bc08fe016c1f5af28be49954008a56d23e64`.
The package payload matches `0121101650fd8e931af8d09cadb23bd43f6fefbd` including the materials CSV fix.
Only METADATA, WHEEL and RECORD differ. This wheel is specific to the repository installers.

The base wheel supports Ryan Tools CI. The normal installers and developer requirements
select `[mesh]` for PyVista and VTK. Run `python repo-scripts/vendor_pytuflow_wheel.py`
to verify the archive against the committed digest and [build record](provenance.json).
