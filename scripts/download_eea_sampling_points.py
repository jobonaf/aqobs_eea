#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
download_eea_sampling_points.py
Description: Download EEA Sampling Points (SPO)
Author: Giovanni Bonafè | ARPA FVG
Created: 2026-05-26
"""

import requests
import argparse
import logging
from pathlib import Path
import time
import sys
import pandas as pd

# ------------------------------------------------------------
# Logging
# ------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

API_URL = "https://eeadmz1-downloads-api-appservice.azurewebsites.net/"
ENDPOINT = "List"


# ------------------------------------------------------------
# API request
# ------------------------------------------------------------
def make_api_request(url, payload, max_retries=3):
    for attempt in range(max_retries):
        try:
            response = requests.post(url, json=payload, timeout=30)
            response.raise_for_status()
            return response.json()

        except Exception as e:
            logger.warning(f"Attempt {attempt+1}/{max_retries} failed: {e}")
            if attempt < max_retries - 1:
                time.sleep(2 ** attempt)

    raise Exception("Failed API request")


# ------------------------------------------------------------
# Parsing (robusto a schema variabile)
# ------------------------------------------------------------
def parse_spos(json_data, debug=False):

    records = []

    if not json_data:
        return pd.DataFrame()

    # Caso 1: lista di dict
    if isinstance(json_data, list):

        for item in json_data:

            # alcuni payload possono avere nested structures
            if isinstance(item, dict):

                local_id = item.get("localId") or item.get("id")
                lat = item.get("latitude") or item.get("lat")
                lon = item.get("longitude") or item.get("lon")
                country = item.get("countryCode") or item.get("country")

                # fallback: nested dict
                if not local_id and "samplingPoint" in item:
                    sp = item["samplingPoint"]
                    local_id = sp.get("localId")
                    lat = sp.get("latitude")
                    lon = sp.get("longitude")

                if local_id:
                    records.append({
                        "SamplingPoint_clean": local_id,
                        "Latitude": lat,
                        "Longitude": lon,
                        "Countrycode": country
                    })

    # Caso 2: dict con chiave "items"
    elif isinstance(json_data, dict):
        items = json_data.get("items") or json_data.get("data")

        if items:
            for item in items:
                local_id = item.get("localId") or item.get("id")
                lat = item.get("latitude")
                lon = item.get("longitude")
                country = item.get("countryCode")

                if local_id:
                    records.append({
                        "SamplingPoint_clean": local_id,
                        "Latitude": lat,
                        "Longitude": lon,
                        "Countrycode": country
                    })

    df = pd.DataFrame(records)

    if df.empty:
        return df

    df = df.drop_duplicates("SamplingPoint_clean")

    if debug:
        logger.debug(f"Sample rows:\n{df.head()}")

    return df


# ------------------------------------------------------------
# Main
# ------------------------------------------------------------
def main():

    parser = argparse.ArgumentParser(
        description="Download EEA Sampling Points (SPO)"
    )

    parser.add_argument("--email", required=True)
    parser.add_argument("--countries", nargs="+", default=["IT"])
    parser.add_argument("--dataset", choices=["E1a", "E2a"], default="E2a")
    parser.add_argument("--download-dir", default="metadata")
    parser.add_argument("--output", default="sampling_points.csv")
    parser.add_argument("--verbose", action="store_true")

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    dataset_codes = {"E1a": 2, "E2a": 1}

    download_dir = Path(args.download_dir)
    download_dir.mkdir(parents=True, exist_ok=True)

    output_path = download_dir / args.output

    payload = {
        "countries": args.countries,
        "cities": [],
        "pollutants": [],
        "dataset": dataset_codes[args.dataset],
        "email": args.email,
        "type": "SPO"   # 🔑 fondamentale
    }

    logger.info("=" * 60)
    logger.info("EEA SAMPLING POINTS DOWNLOAD")
    logger.info(f"Countries: {args.countries}")
    logger.info(f"Dataset: {args.dataset}")
    logger.info(f"Output: {output_path}")
    logger.info("=" * 60)

    try:
        json_data = make_api_request(API_URL + ENDPOINT, payload)

        if args.verbose:
            logger.debug(f"Raw response type: {type(json_data)}")

        df = parse_spos(json_data, debug=args.verbose)

        if df.empty:
            logger.warning("No sampling points returned")

            if args.verbose:
                logger.debug(json_data)

        else:
            df.to_csv(output_path, index=False)
            logger.info(f"Saved {len(df)} sampling points")

    except Exception as e:
        logger.error(f"Download failed: {e}")
        sys.exit(1)

    logger.info("=" * 60)
    logger.info("DONE")


if __name__ == "__main__":
    main()
