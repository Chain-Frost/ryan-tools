# Initialiser engineering QA — #243 and #245

Read-only checks on an already built project; no model inputs or source
rasters are modified. These checks supplement the existing native parity
runner and do not replace engineering review.

```python
import json
from pathlib import Path

from ryan_library.orchestrators.tuflow.initialiser.engineering_verification import (
    verify_entry_routing,
    verify_exclusion_interfaces,
    verify_reach_routing,
)

project = Path(r"YOUR_NEW_PROJECT")
qa = {
    "entries": verify_entry_routing(project),
    "reaches": verify_reach_routing(project),
    "exclusions": verify_exclusion_interfaces(project, scenario="EXG"),
}
print(json.dumps(qa, indent=2))
```

- Reach QA reopens the complete contributing and detailed partitions and checks
  cumulative area independently against the saved D8 grid. The same D8 upstream
  counter is used by production and QA, not a second hydrological model.
  Downstream labels are checked against actual successors when retained; edges
  through omitted detailed cells are counted separately for review.
- Entry QA checks exact exterior union, nonoverlap within each individual AOI,
  cumulative area (including that AOI), separate inlet/outlet identities, and
  backward traversal of each entry partition. Paths are checked against actual
  D8 directions, maximum connected distance, original analysis DEM endpoint
  elevations and signed equal-area slope. Nested AOI cumulative areas are never
  summed. No watercourse grouping is inferred.
- Exclusion QA checks supplied-union intersection, exact polygon area removal,
  AOI/buffer preservation, code/rainfall identity and the cardinal location.
  The all-touched D8 interface inventory conservatively overbounds exclusion
  cells. Each touched cell is attributed once to its first exit, with the exact
  polygon intersection area summed within that D8 partition. The remaining
  unassigned cells and area are reported separately. These are not hydraulic
  boundary locations, runoff volumes, discharge or substitute hydrographs. Partial-cell crossings,
  unresolved directions and excluded areas with no resolved exit require
  engineering review. Even zero candidates does not establish zero missing flow.

Synthetic tests exercise two independent signed-negative entry paths, reach
area checks, overlapping exclusion geometry counted once and an omitted-to-
retained D8 edge. Representative model, terrain and hydraulic acceptance
remain separately recorded under #243, #244 and #245. Do not reinterpret the
reported signed slope or use the inventory as automatically generated BCs.

## 2026-12-04 corrective software verification

A synthetic repeat of the reported buffered-polygon case, including a Fiona
GeoPackage round trip on Shapely 2.1.2 / GEOS 3.13.1, reproduced a false
`active.covers(buffer)` predicate although `buffer.difference(active)` was
empty (zero missing area). Reconstructed active geometry was topologically
equal to the persisted active geometry. Verify an exactly empty buffer
remainder together with the existing exact active/expected equality, not
an expanded numerical tolerance. Added a genuinely damaged protected-area
control and correct/incorrect entry-status tests against persisted omitted
cell selection. The synthetic control does not constitute native project
acceptance; representative validation remains deferred.
