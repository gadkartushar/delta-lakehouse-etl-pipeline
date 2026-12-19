"""Flatten record-style XML (e.g. NYC Open Data / Socrata exports) into a list of dicts.

A 'record' is any element that has children and whose children are all leaf elements.
Wrapper elements (children that themselves have children) are skipped, so this works for
<response><row><row>...fields...</row></row></response> style files without hard-coding the shape.
"""
import re
import xml.etree.ElementTree as ET


def snake(name: str) -> str:
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()


def flatten_records(xml_path: str) -> list:
    root = ET.parse(xml_path).getroot()
    records = []
    for el in root.iter():
        children = list(el)
        if not children or any(len(c) > 0 for c in children):
            continue
        rec = {snake(k): v for k, v in el.attrib.items()}
        for c in children:
            text = (c.text or "").strip()
            rec[snake(c.tag)] = text or None
        records.append(rec)
    return records
