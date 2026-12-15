#!/usr/bin/env python3
"""
Download every public source on your laptop, for workspaces that can't reach the internet freely
(Databricks Free Edition), then upload them to the Unity Catalog volume the notebooks read in `volume` mode.

    python3 scripts/fetch_sources.py --catalog workspace [--schema-prefix gd_] [--out ./raw_sources]
                                     [--aemo-days 30] [--upload] [--profile <cli profile>]

Needs Python 3.9+ (standard library only) and, for --upload, the Databricks CLI. The Open Charge Map API key is read
from $OCM_API_KEY or asked for. Nothing is committed to the repo: the output folder is git-ignored.
"""
import argparse
import csv
import getpass
import os
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "notebooks"))
import sources  # noqa: E402  (shared with the notebooks, so the files and layout are identical)


STEPS = ["core", "regions", "income", "cer", "fuel", "aemo", "cars", "policy"]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema-prefix", default="")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "raw_sources"))
    ap.add_argument("--aemo-days", type=int, default=30, help="days of AEMO grid history to download (default 30)")
    ap.add_argument("--skip", nargs="*", default=[], choices=STEPS,
                    help="steps to skip (e.g. to re-run only the weekly ones)")
    ap.add_argument("--upload", action="store_true", help="upload to the volume with the Databricks CLI when done")
    ap.add_argument("--profile", default="")
    ap.add_argument("--abs-source", default="auto", choices=["auto", "snapshot"],
                    help="auto = ABS, else the 2021 Census/SEIFA extract in data/snapshots if ABS is down; snapshot = always the extract")
    ap.add_argument("--census-year", default="latest",
                    help="latest (default) = the newest Census DataPack on the ABS site, or a year such as 2021")
    ap.add_argument("--only", nargs="*", default=[], choices=STEPS,
                    help="run only these steps (e.g. --only policy, which deploy.sh uses on Free Edition)")
    args = ap.parse_args()
    if args.only:
        args.skip = [s for s in STEPS if s not in args.only]

    out = os.path.abspath(args.out)
    bronze = f"{args.schema_prefix}bronze"
    volume_root = f"/Volumes/{args.catalog}/{bronze}/raw_sources"
    os.makedirs(out, exist_ok=True)
    print(f"Downloading to {out} (uploads to {volume_root})")

    if "core" not in args.skip:
        key = os.environ.get("OCM_API_KEY") or getpass.getpass("Open Charge Map API key (free, openchargemap.org): ")
        print("Core sources: Census, SEIFA, BITRE, CER, ABS boundaries, suburb names, Open Charge Map")
        sources.core(out, key.strip(), volume_root=volume_root, abs_source=args.abs_source, census_year=args.census_year)
    if "regions" not in args.skip:
        print("ABS SA4 regions")
        sources.sa4(out)
    if "income" not in args.skip:
        print("ATO taxable income by postcode (Taxation Statistics, newest year)")
        sources.ato_income(out)
    if "cer" not in args.skip:
        print("CER solar 2001-2010 and home batteries")
        sources.cer_extra(out)
    if "fuel" not in args.skip:
        print("AIP Adelaide fuel prices and DCCEEW petroleum statistics")
        sources.fuel(out)
    if "aemo" not in args.skip:
        print(f"AEMO NEMWeb grid data, last {args.aemo_days} days")
        sources.aemo(out, days=args.aemo_days)
    if "cars" not in args.skip:
        print("Car brand pages (data/vehicle_sources.csv)")
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "vehicle_sources.csv"), newline="") as f:
            rows = list(csv.DictReader(f))
        for r in rows:
            r["enabled"] = r["enabled"].strip().lower() == "true"
        sources.save_vehicle_pages(out, sources.vehicle_pages(rows))

    if "policy" not in args.skip:
        print("Official EV and solar policy documents (policy_docs/INDEX.md)")
        for name, status in sources.policy_docs(out).items():
            if status.startswith("not downloaded"):
                print(f"    -> save {sources.POLICY_DOCS[name]} as {out}/policy_docs/{name}.pdf in your browser to include it")

    if args.upload:
        cmd = ["databricks", "fs", "cp", "-r", "--overwrite", out, f"dbfs:{volume_root}"]
        if args.profile:
            cmd += ["--profile", args.profile]
        print(" ".join(cmd))
        subprocess.run(cmd, check=True)
    else:
        print(f"\nNext: databricks fs cp -r --overwrite {out} dbfs:{volume_root}")


if __name__ == "__main__":
    main()
