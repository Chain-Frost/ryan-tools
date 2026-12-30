# Examples

These examples show how to use maintained `ryan_library` APIs directly. For standard project workflows, start with a
maintained wrapper under [`ryan-scripts`](../ryan-scripts/README.md); wrappers retain editable paths and settings while
the library supplies reusable processing.

- [TUFLOW API examples](tuflow/README.md): filename parsing, processors, batch loading, PO checks and POMM summaries.
- [DataFrame and export examples](dataframes/README.md): shared table helpers and Excel/Parquet export.
- [`tuflow_workflow_demo.ipynb`](tuflow_workflow_demo.ipynb): notebook-oriented TUFLOW exploration.
- [`logging_usage.py`](logging_usage.py): serial, multiprocessing and notebook-safe Loguru setup.
- [`culvert_project.toml`](culvert_project.toml): complete schema-versioned culvert project with mixed groups,
  roadway overtopping, fixed and Manning-channel tailwater, scenarios, an alternative and a sourced roughness
  sensitivity study.

Copy an example into project code and replace its paths, filters and output names. Do not edit installed package files.

## Engineering examples

Run the following commands from the Ryan Tools checkout in an environment with the named packages.
The examples verify their synthetic numerical controls and fail on disagreement.
Read the [engineering guide](../ryan_library/resources/mcp/engineering.md) for interpretation and limitations.

| Command | Dependencies | Expected control |
| --- | --- | --- |
| `python examples/engineering/catchment_to_regional_flow.py` | Ryan Tools including Spatial and Hydrology, with rasterio and pyproj | 1,000 km² catchment, Q100 about 2,080.832 m³/s |
| `python examples/engineering/compare_frequency.py` | FFA Toolkit CLI and Ryan Hydrology with analysis | 21.675 versus 22.000 m³/s at 1% AEP |
| `python examples/engineering/check_storm_export.py` | PMP Toolkit with models and PyRORB | 5 mm including a dry interval, equivalent to 5,000 m³ over 1 km² |
| `python examples/engineering/tuflow_critical_event_report.py` | Ryan Tools with its specialist dependencies | 60 minutes, mean 30 m³/s, selected TP03 peak 20 m³/s |
| `python examples/engineering/ifd_to_tuflow_storm.py` | Ryan Tools with Hydrology and PyTUFLOW | 24 mm gross rain over 60 minutes, equivalent to 24,000 m³ on 1 km² |
| `python examples/engineering/tuflow_to_crossing.py` | Ryan Tools with TUFLOW, Crossings and the culvert solver | Q 6 m³/s, coincident tailwater 10.2 m AHD, headwater 11.210 m AHD |

See the [exchange conventions](../docs/WORKFLOW_EXAMPLES.md#exchange-engineering-data-between-packages) for the retained frequency, clock, unit and source information.

Use the [PyRomb example](https://github.com/Chain-Frost/pyromb/blob/main/examples/catg_workflow.py)
from its own checkout with `python examples/catg_workflow.py new-output`. For the
[culvert comparison](https://github.com/Chain-Frost/ryan-culverts/blob/ba354d645aa62be56c3265143d688bde63366c02/docs/culvert-sizing-example.md),
use the solver repository's matched inputs. Both projects own their regression evidence.
