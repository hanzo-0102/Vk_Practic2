#!/usr/bin/env python3
import os
import sys
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from render_architecture import EDGES, LEGEND, NODES

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "architecture.drawio")

VERTEX_STYLE = (
    "rounded=1;whiteSpace=wrap;html=1;"
    "fillColor={fill};strokeColor={stroke};fontSize=12;"
)
EDGE_STYLE = (
    "edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;"
    "endArrow=block;endFill=1;strokeColor=#333333;fontSize=10;"
    "labelBackgroundColor=#ffffff;"
)
TEXT_STYLE = "text;html=1;align=left;verticalAlign=middle;fontSize={size};"


def add_vertex(root, cell_id, value, style, x, y, w, h):
    cell = ET.SubElement(
        root, "mxCell",
        {"id": cell_id, "value": value, "style": style,
         "vertex": "1", "parent": "1"},
    )
    ET.SubElement(
        cell, "mxGeometry",
        {"x": str(x), "y": str(y), "width": str(w), "height": str(h),
         "as": "geometry"},
    )


def node_value(node):
    _, _, _, _, _, title, subtitle = node
    lines = "<br>".join(subtitle)
    return f'<b>{title}</b><br><font style="font-size:10px">{lines}</font>'


def add_edge(root, cell_id, value, style, source, target):
    cell = ET.SubElement(
        root, "mxCell",
        {"id": cell_id, "value": value, "style": style,
         "edge": "1", "parent": "1", "source": source, "target": target},
    )
    ET.SubElement(cell, "mxGeometry", {"relative": "1", "as": "geometry"})


def main():
    mxfile = ET.Element(
        "mxfile",
        {
            "host": "app.diagrams.net",
            "modified": "2026-11-24T22:00:00.000Z",
            "agent": "SourceCraft",
            "version": "24.7.17",
        },
    )
    diagram = ET.SubElement(
        mxfile, "diagram",
        {"id": "svb-variant2", "name": "Variant 2 - Streaming vs Batch"},
    )
    model = ET.SubElement(
        diagram, "mxGraphModel",
        {
            "dx": "1400", "dy": "900", "grid": "1", "gridSize": "10",
            "guides": "1", "tooltips": "1", "connect": "1", "arrows": "1",
            "fold": "1", "page": "1", "pageScale": "1",
            "pageWidth": "1100", "pageHeight": "1080",
            "math": "0", "shadow": "0",
        },
    )
    root = ET.SubElement(model, "root")
    ET.SubElement(root, "mxCell", {"id": "0"})
    ET.SubElement(root, "mxCell", {"id": "1", "parent": "0"})

    add_vertex(
        root, "title",
        "<b>Вариант 2 — поток событий без потерь и задвоений (Lambda)</b>",
        TEXT_STYLE.format(size=15), 40, 24, 600, 26,
    )
    add_vertex(
        root, "legTitle", "<b>Легенда</b>",
        TEXT_STYLE.format(size=13), 700, 20, 280, 20,
    )
    for i, ((fill, stroke), text) in enumerate(LEGEND):
        y = 50 + i * 28
        add_vertex(
            root, f"legSwatch{i}", "",
            f"rounded=1;whiteSpace=wrap;html=1;fillColor={fill};strokeColor={stroke};",
            700, y, 20, 20,
        )
        add_vertex(
            root, f"legText{i}", text,
            TEXT_STYLE.format(size=10), 728, y, 250, 20,
        )

    for node_id, node in NODES.items():
        x, y, w, h, (fill, stroke), _, _ = node
        add_vertex(
            root, node_id, node_value(node),
            VERTEX_STYLE.format(fill=fill, stroke=stroke), x, y, w, h,
        )

    for i, (source, target, label, dashed) in enumerate(EDGES, start=1):
        style = EDGE_STYLE + ("dashed=1;" if dashed else "")
        add_edge(root, f"e{i}", label, style, source, target)

    ET.indent(mxfile, space="  ")
    with open(OUT, "wb") as fh:
        fh.write(b'<?xml version="1.0" encoding="UTF-8"?>\n')
        fh.write(ET.tostring(mxfile, encoding="utf-8"))
        fh.write(b"\n")
    print(f"saved {OUT}")


if __name__ == "__main__":
    main()
