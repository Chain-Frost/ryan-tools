# Candidate regional boundary review

The regional project workflow accepts an optional, SHA-256-pinned
`regional_boundary_catalogue` input. The catalogue is a *candidate-only*
diagnostic, not reviewed method-selection evidence. No method is activated or
excluded using this input. The existing `regional_selection` contract remains
the independent engineering-reviewed route for calculation. Do not substitute
a candidate overlap for an approved regional assessment.

Keep the source GeoPackages unchanged, in GDA2020 / Australian Albers
(EPSG:9473). Use a separate JSON catalogue with source paths relative to the
catalogue, a complete mapping of each layer's actual feature IDs, and the
source SHA-256. All original attributes, including nulls, are retained in the
audit. A catalogue entry can use an explicitly documented proposed canonical
key without rewriting the GIS attribute. An ARR1987 zone combining several
method regions must not be mapped to a single region without evidence.

Example project config field:

```json
{
  "regional_boundary_catalogue": {
    "path": "boundaries/catalogue.json",
    "sha256": "<SHA-256 of catalogue>",
    "review_evidence": "Engineer-reviewed candidate boundaries; not approved"
  }
}
```

Example catalogue (illustrative only):

```json
{
  "schema": "regional-boundary-candidates-v1",
  "catchment_layer": "catchments",
  "catchment_id_field": "catchment_id",
  "nearby_km": 10,
  "datasets": [
    {
      "family": "ARR1987",
      "input": {
        "path": "regions.gpkg",
        "sha256": "<SHA-256 of source GeoPackage>",
        "review_evidence": "Trace source and review history"
      },
      "layer": "regions",
      "features": {
        "1": {
          "key": "arr1987_zone_1",
          "method_region": "south_west",
          "note": "Candidate pending source and topology approval"
        }
      }
    }
  ]
}
```

Supported candidate families are ARR1987, RFFE, RFFE fringe and Flavell.
RFFE identifiers must not be mapped to local ARR1987 or Flavell methods.
Do not treat an official RFFE fringe as an arbitrary proximity buffer.

The project requires the existing sealed geometry manifest and geometry review,
including the pinned `catchments.gpkg` polygon output. Catchment polygons are
transformed to EPSG:9473 using their declared CRS. A finite nonnegative
`nearby_km` is mandatory; 10 km is an illustrative trial value, not a published
applicability limit. It is independent of the approved selection radius.
The polygon comparison records the area overlap divided by full catchment area,
and approximate planar minimum distances to each candidate polygon and its
edge in km. The distance is a screening metric, not a geodesic measurement.
Zero radius retains genuine crossings and touches. Positive overlaps are
reported independently, including possible overlaps between source regions;
percentages need not sum to 100%. Held geometry receives no measurements.

The audit differentiates covered, covered near edge, boundary crossing,
boundary touch, nearby comparison, and outside search radius. It retains every
feature observation, while the workbook's Method Applicability sheet reports
intersecting and nearby candidates only, with held and no-candidate status.
The separate method inventory still reports every implemented method.

Outputs `regional_boundary_catalogue.json` and
`regional_boundary_audit.json` are sealed in the project manifest. The original
input bytes are verified before and after use. The catalogue and source files
must be re-pinned after an authorised update. Candidate reporting is available
with the consolidated report, not the legacy report.

Future approved geography workflow: confirm source, topology, regional mapping
and distance policy; aggregate zones sharing one method; test regional
crossings and near-boundary cases with representative real catchments.
Calculate each eligible distinct method using full catchment descriptors and
published applicability and input checks, mark crossing and nearby results as
comparisons, and do not area-weight or adopt a discharge merely because of its
geographic overlap. RFFE estimates remain subject to reviewed RFFE evidence and
the RFFE methodology. No additional RFFP regions are implied by these files.
