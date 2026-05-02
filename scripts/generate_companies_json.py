"""
Step 0: Read data/GNEM_final_data.xslx and generate config/companies.json.
Must be run before any other pipeline component.
"""

import json
import math
import os
import sys

import pandas as pd

REQUIRED_COLUMNS = [
    "Company", "Category", "Industry Group", "Updated Location",
    "Address", "Latitude", "Longitude", "Primary Facility Type",
    "EV Supply Chain Role", "Primary OEMs", "Supplier or Affiliation Type",
    "Employment", "Product / Service", "EV / Battery Relevant",
    "Classification Method",
]

QUERY_FAMILIES = {
    "Yes":      [1, 2, 3, 4, 5, 6, 7, 8],
    "Indirect": [1, 2, 3, 4, 6, 7],
    "No":       [1, 3, 7],
}

PRIORITY = {"Yes": 1, "Indirect": 2, "No": 3}

INPUT_PATH = "data/GNEM_final_data.xslx"
OUTPUT_PATH = "config/companies.json"
EXPECTED_ROW_COUNT = 205


def extract_county(location):
    if not location or (isinstance(location, float) and math.isnan(location)):
        return None
    s = str(location).strip()
    if "," not in s:
        return None
    after_comma = s.split(",", 1)[1].strip()
    if after_comma.endswith(" County"):
        after_comma = after_comma[:-7].strip()
    return after_comma if after_comma else None


def map_ev_relevant(val):
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return "No"
    v = str(val).strip()
    if not v or v == "nan":
        return "No"
    if v == "Public OEM footprint / supplier listing":
        return "Yes"
    if v in ("Yes", "Indirect", "No"):
        return v
    return "No"


def to_int_or_none(val):
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return None
    try:
        return int(float(str(val)))
    except (ValueError, TypeError):
        return None


def to_float_or_none(val):
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return None
    try:
        result = float(val)
        return None if math.isnan(result) else result
    except (ValueError, TypeError):
        return None


def to_str_or_none(val):
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return None
    s = str(val).strip()
    return s if s and s != "nan" else None


def main():
    # Resolve path relative to repo root
    script_dir = os.path.dirname(os.path.abspath(__file__))
    repo_root = os.path.dirname(script_dir)
    input_path = os.path.join(repo_root, INPUT_PATH)
    output_path = os.path.join(repo_root, OUTPUT_PATH)

    if not os.path.exists(input_path):
        print(f"ERROR: Input file not found: {input_path}", file=sys.stderr)
        sys.exit(1)

    print(f"Reading: {input_path}")
    try:
        df = pd.read_excel(input_path, engine="openpyxl", sheet_name="Sheet1")
    except Exception as e:
        print(f"ERROR: Cannot open workbook: {e}", file=sys.stderr)
        sys.exit(1)

    # Validate columns
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        print(f"ERROR: Missing required columns: {missing}", file=sys.stderr)
        sys.exit(1)

    # Validate row count
    row_count = len(df)
    if row_count != EXPECTED_ROW_COUNT:
        print(
            f"WARNING: Expected {EXPECTED_ROW_COUNT} rows but found {row_count}.",
            file=sys.stderr,
        )
    else:
        print(f"Row count: {row_count} (OK)")

    companies = []
    for _, row in df.iterrows():
        ev_rel = map_ev_relevant(row.get("EV / Battery Relevant"))
        priority = PRIORITY[ev_rel]
        query_families = QUERY_FAMILIES[ev_rel]

        entry = {
            "company_name":            to_str_or_none(row.get("Company")) or "",
            "location":                to_str_or_none(row.get("Updated Location")),
            "county":                  extract_county(row.get("Updated Location")),
            "category":                to_str_or_none(row.get("Category")),
            "industry_group":          to_str_or_none(row.get("Industry Group")),
            "ev_relevant":             ev_rel,
            "ev_supply_chain_role":    to_str_or_none(row.get("EV Supply Chain Role")),
            "product_service":         to_str_or_none(row.get("Product / Service")),
            "primary_oems":            to_str_or_none(row.get("Primary OEMs")),
            "supplier_affiliation_type": to_str_or_none(row.get("Supplier or Affiliation Type")),
            "employment":              to_int_or_none(row.get("Employment")),
            "facility_type":           to_str_or_none(row.get("Primary Facility Type")),
            "address":                 to_str_or_none(row.get("Address")),
            "latitude":                to_float_or_none(row.get("Latitude")),
            "longitude":               to_float_or_none(row.get("Longitude")),
            "known_website":           None,
            "known_oem_links":         [],
            "priority":                priority,
            "query_families":          query_families,
        }
        companies.append(entry)

    # Sort: priority asc, then company_name asc
    companies.sort(key=lambda c: (c["priority"], c["company_name"].lower()))

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(companies, f, indent=2, ensure_ascii=False)

    # Summary
    yes_count      = sum(1 for c in companies if c["ev_relevant"] == "Yes")
    indirect_count = sum(1 for c in companies if c["ev_relevant"] == "Indirect")
    no_count       = sum(1 for c in companies if c["ev_relevant"] == "No")

    print(f"\nTotal companies: {len(companies)}")
    print(f"EV Yes (priority 1): {yes_count}")
    print(f"Indirect (priority 2): {indirect_count}")
    print(f"No/General (priority 3): {no_count}")
    print("Query families assigned: confirmed")
    print(f"\nOutput written to: {output_path}")


if __name__ == "__main__":
    main()
