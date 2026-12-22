"""Create opt-in QGIS duration styles from explicit raster provenance outputs.

Only adjacent source legends are read. Existing QML files are never overwritten.
"""

from __future__ import annotations

import colorsys
import csv
import hashlib
import random
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from xml.etree import ElementTree as ET

from ...classes.tuflow_string_classes import TuflowStringParser


@dataclass(slots=True, frozen=True)
class DurationStyleClass:
    minimum_value: int
    maximum_value: int
    label: str
    colour: str


def _source_duration(source_file: str) -> str:
    """Extract a duration such as ``0360m`` from an original source path."""
    parser = TuflowStringParser(source_file)
    duration = parser.duration.original_text if parser.duration is not None else None
    if not duration or parser.tp is None:
        message = f"Could not find a storm duration and temporal pattern in source_file: {source_file!r}"
        raise ValueError(message)
    return duration.removesuffix(".")


def _random_style_colours(count: int, seed: int) -> list[str]:
    """Create distinct random-looking colours repeatably for a product."""
    rng = random.Random(seed)  # noqa: S311 - Repeatable display colours, not security tokens.
    hues = [index / count for index in range(count)]
    rng.shuffle(hues)

    colours: list[str] = []
    for base_hue in hues:
        hue = (base_hue + rng.random() / (count * 2)) % 1.0
        saturation = rng.uniform(0.62, 0.88)
        value = rng.uniform(0.72, 0.94)
        red, green, blue = colorsys.hsv_to_rgb(hue, saturation, value)
        colours.append(f"#{round(red * 255):02x}{round(green * 255):02x}{round(blue * 255):02x}")
    return colours


def read_duration_style_classes(legend_csv: Path, *, seed: int = 21304) -> list[DurationStyleClass]:  # noqa: C901 - Validate IDs before constructing discrete ranges.
    """Read a source legend and collapse contiguous source IDs by duration."""
    with legend_csv.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        required_columns = {"source_id", "source_file"}
        missing_columns = required_columns.difference(reader.fieldnames or ())
        if missing_columns:
            message = f"Missing CSV column(s): {', '.join(sorted(missing_columns))}"
            raise ValueError(message)

        rows: list[tuple[int, str]] = []
        seen_source_ids: set[int] = set()
        for line_number, row in enumerate(reader, start=2):
            try:
                source_id = int((row["source_id"] or "").strip())
            except ValueError as error:
                message = f"Line {line_number}: source_id must be an integer"
                raise ValueError(message) from error
            if source_id < 1 or source_id in seen_source_ids:
                message = f"Line {line_number}: source_id must be positive and unique: {source_id}"
                raise ValueError(message)
            seen_source_ids.add(source_id)
            rows.append((source_id, _source_duration(row["source_file"] or "")))

    if not rows:
        message = "Legend CSV has no data rows"
        raise ValueError(message)

    rows.sort(key=lambda item: item[0])
    grouped_values: dict[str, list[int]] = {}
    for source_id, duration in rows:
        grouped_values.setdefault(duration, []).append(source_id)

    duration_ranges: list[tuple[int, int, str]] = []
    for duration, source_ids in grouped_values.items():
        if any(right != left + 1 for left, right in pairwise(source_ids)):
            message = f"Source IDs for duration {duration} are not contiguous: {source_ids}"
            raise ValueError(message)
        duration_ranges.append((min(source_ids), max(source_ids), duration))

    duration_ranges.sort(key=lambda item: item[0])
    if duration_ranges[0][0] != 1:
        message = "Source IDs must start at 1"
        raise ValueError(message)
    for previous, current in pairwise(duration_ranges):
        if previous[1] + 1 != current[0]:
            message = (
                "duration ranges are not adjacent: "
                f"{previous[2]} ends at {previous[1]} and "
                f"{current[2]} starts at {current[0]}"
            )
            raise ValueError(message)

    name_hash = int.from_bytes(hashlib.sha256(legend_csv.name.encode("utf-8")).digest()[:8], "big")
    colours = _random_style_colours(len(duration_ranges), seed ^ name_hash)
    return [
        DurationStyleClass(
            minimum_value=minimum_value,
            maximum_value=maximum_value,
            label=duration,
            colour=colour,
        )
        for (minimum_value, maximum_value, duration), colour in zip(duration_ranges, colours, strict=True)
    ]


def build_duration_qml(minutes: list[int], *, seed: int = 21304) -> str:
    """Style band one of a classified grid whose values are actual duration minutes."""
    if not minutes or minutes != sorted(set(minutes)) or any(type(m) is not int or m <= 0 for m in minutes):
        msg = "Supply strictly increasing positive whole duration minutes"
        raise ValueError(msg)
    colours = _random_style_colours(len(minutes), seed)
    return build_source_qml(
        [
            DurationStyleClass(value, value, f"{value} min", colour)
            for value, colour in zip(minutes, colours, strict=True)
        ]
    )


def build_source_qml(classes: list[DurationStyleClass]) -> str:
    """Build a QGIS discrete raster style with one legend item per duration."""
    root = ET.Element(
        "qgis",
        {
            "version": "3.34.0",
            "styleCategories": "Symbology",
            "hasScaleBasedVisibilityFlag": "0",
            "maxScale": "0",
            "minScale": "100000000",
        },
    )
    pipe = ET.SubElement(root, "pipe")
    provider = ET.SubElement(pipe, "provider")
    ET.SubElement(
        provider,
        "resampling",
        {
            "enabled": "false",
            "maxOversampling": "2",
            "zoomedInResamplingMethod": "nearestNeighbour",
            "zoomedOutResamplingMethod": "nearestNeighbour",
        },
    )
    renderer = ET.SubElement(
        pipe,
        "rasterrenderer",
        {
            "type": "singlebandpseudocolor",
            "band": "1",
            "opacity": "1",
            "alphaBand": "-1",
            "nodataColor": "",
            "classificationMin": str(classes[0].minimum_value),
            "classificationMax": str(classes[-1].maximum_value),
        },
    )
    transparency = ET.SubElement(renderer, "rasterTransparency")
    single_value_list = ET.SubElement(transparency, "singleValuePixelList")
    ET.SubElement(
        single_value_list,
        "pixelListEntry",
        {"min": "0", "max": "0", "percentTransparent": "100"},
    )
    raster_shader = ET.SubElement(renderer, "rastershader")
    colour_ramp_shader = ET.SubElement(
        raster_shader,
        "colorrampshader",
        {
            "colorRampType": "DISCRETE",
            "classificationMode": "1",
            "clip": "1",
            "minimumValue": str(classes[0].minimum_value),
            "maximumValue": str(classes[-1].maximum_value),
            "labelPrecision": "0",
        },
    )
    for style_class in classes:
        ET.SubElement(
            colour_ramp_shader,
            "item",
            {
                "value": str(style_class.maximum_value),
                "label": style_class.label,
                "color": style_class.colour,
                "alpha": "255",
            },
        )
    ET.SubElement(
        pipe,
        "brightnesscontrast",
        {"brightness": "0", "contrast": "0", "gamma": "1"},
    )
    ET.SubElement(
        pipe,
        "huesaturation",
        {
            "saturation": "0",
            "grayscaleMode": "0",
            "colorizeOn": "0",
            "colorizeRed": "255",
            "colorizeGreen": "128",
            "colorizeBlue": "128",
            "colorizeStrength": "100",
        },
    )
    ET.SubElement(pipe, "rasterresampler", {"maxOversampling": "2"})
    ET.SubElement(root, "blendMode").text = "0"
    ET.indent(root, space="  ")
    body = ET.tostring(root, encoding="unicode", short_empty_elements=True)
    return '<?xml version="1.0" encoding="UTF-8"?>\n' + body + "\n"


def write_source_duration_style(source_raster: Path, *, seed: int = 21304) -> Path:
    """Write one new adjacent QML; refuse existing destinations, including links."""
    if not source_raster.is_file():
        msg = f"Source raster was not found: {source_raster}"
        raise FileNotFoundError(msg)
    output = source_raster.with_suffix(".qml")
    legend = source_raster.with_name(f"{source_raster.stem}_legend.csv")
    content = build_source_qml(read_duration_style_classes(legend, seed=seed))
    # Exclusive creation also refuses dangling links and destinations raced into place.
    with output.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(content)
    return output
