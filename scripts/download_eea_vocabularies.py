#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
download_eea_vocabularies.py
Description: Downloads EEA vocabularies without parsing
Author: Giovanni Bonafè | ARPA-FVG
Created: 2025-11-04
Modified: 2026-05-26
"""

import requests
import json
from pathlib import Path
from datetime import datetime, timedelta
import time
import argparse
import sys
import logging

# ------------------------------------------------------------
# Logging
# ------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# ------------------------------------------------------------
# Vocabularies
# ------------------------------------------------------------
VOCABULARIES = {
    'pollutant': 'https://dd.eionet.europa.eu/vocabulary/aq/pollutant/json',
    'quality_flag': 'https://dd.eionet.europa.eu/vocabulary/aq/observationverification/json',
    'unit': 'https://dd.eionet.europa.eu/vocabulary/uom/concentration/json',
    'aggregation_process': 'https://dd.eionet.europa.eu/vocabulary/aq/aggregationprocess/json',
    'station_type': 'https://dd.eionet.europa.eu/vocabulary/aq/stationclassification/json',
    'measurement_method': 'https://dd.eionet.europa.eu/vocabulary/aq/measurementmethod/json',
    'sampling_method': 'https://dd.eionet.europa.eu/vocabulary/aq/samplingmethod/json',
}

CACHE_DURATION = timedelta(days=7)

# ------------------------------------------------------------
# Helpers
# ------------------------------------------------------------
def ensure_cache_dir(cache_dir: Path):
    cache_dir.mkdir(parents=True, exist_ok=True)
    logger.debug(f"Cache directory: {cache_dir.absolute()}")


def is_cache_valid(cache_file: Path) -> bool:
    if not cache_file.exists():
        return False

    file_time = datetime.fromtimestamp(cache_file.stat().st_mtime)
    cache_age = datetime.now() - file_time

    if cache_age < CACHE_DURATION:
        logger.debug(f"Cache valid: {cache_file.name} ({cache_age.days}d old)")
        return True
    else:
        logger.debug(f"Cache expired: {cache_file.name} ({cache_age.days}d old)")
        return False


def download_vocabulary(url: str, max_retries: int = 3) -> dict:
    for attempt in range(max_retries):
        try:
            logger.debug(f"Attempt {attempt+1}/{max_retries}: {url}")

            response = requests.get(url, timeout=30)

            if response.status_code == 500:
                logger.warning("Server error 500")
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)
                continue

            response.raise_for_status()
            return response.json()

        except Exception as e:
            logger.warning(f"Attempt {attempt+1} failed: {e}")
            if attempt < max_retries - 1:
                time.sleep(2 ** attempt)

    raise Exception("Failed to download vocabulary")


def download_and_save_vocabulary(vocabulary_type: str,
                                cache_dir: Path,
                                force_refresh: bool = False) -> bool:

    ensure_cache_dir(cache_dir)

    cache_file = cache_dir / f"{vocabulary_type}.json"

    # usa cache se valido
    if not force_refresh and is_cache_valid(cache_file):
        size_kb = cache_file.stat().st_size / 1024
        logger.info(f"Using cached {vocabulary_type} ({size_kb:.1f} KB)")
        return True

    url = VOCABULARIES.get(vocabulary_type)
    if not url:
        logger.error(f"Unknown vocabulary: {vocabulary_type}")
        return False

    try:
        logger.info(f"Downloading {vocabulary_type}...")
        json_data = download_vocabulary(url)

        with open(cache_file, "w", encoding="utf-8") as f:
            json.dump(json_data, f, indent=2, ensure_ascii=False)

        size_kb = cache_file.stat().st_size / 1024
        logger.info(f"✓ Saved {vocabulary_type} ({size_kb:.1f} KB)")
        return True

    except Exception as e:
        logger.error(f"Failed {vocabulary_type}: {e}")
        if cache_file.exists():
            cache_file.unlink()
        return False


# ------------------------------------------------------------
# Utilities
# ------------------------------------------------------------
def test_vocabulary_access():
    logger.info("Testing vocabulary accessibility...")
    logger.info("=" * 50)

    results = {}

    for vocab_type, url in VOCABULARIES.items():
        logger.info(f"Testing {vocab_type}...")
        try:
            response = requests.head(url, timeout=10)
            if response.status_code == 200:
                logger.info("✓ OK")
                results[vocab_type] = True
            else:
                logger.warning(f"✗ HTTP {response.status_code}")
                results[vocab_type] = False
        except Exception as e:
            logger.error(f"✗ ERROR - {e}")
            results[vocab_type] = False

    logger.info("=" * 50)
    return results


def list_all_vocabularies():
    logger.info("Available vocabularies:")
    for v in VOCABULARIES.keys():
        logger.info(f"  - {v}")


# ------------------------------------------------------------
# Main
# ------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(
        description="Download EEA vocabularies (raw JSON)"
    )

    parser.add_argument("--vocabulary", nargs="+",
                        choices=list(VOCABULARIES.keys()) + ["all"],
                        default=["all"],
                        help="Vocabulary to download")

    parser.add_argument("--download-dir", type=str, default="eea_vocabularies",
                        help="Directory to save vocabularies")

    parser.add_argument("--force", action="store_true",
                        help="Force refresh")

    parser.add_argument("--list", action="store_true")
    parser.add_argument("--test", action="store_true")
    parser.add_argument("--verbose", action="store_true")

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    if args.list:
        list_all_vocabularies()
        return

    if args.test:
        test_vocabulary_access()
        return

    if "all" in args.vocabulary:
        vocabularies = list(VOCABULARIES.keys())
    else:
        vocabularies = args.vocabulary

    cache_dir = Path(args.download_dir)

    logger.info("=" * 50)
    logger.info("EEA VOCABULARY DOWNLOAD")
    logger.info(f"Download directory: {cache_dir.absolute()}")
    logger.info(f"Force refresh: {args.force}")
    logger.info("=" * 50)

    success = []
    failed = []

    for vocab in vocabularies:
        ok = download_and_save_vocabulary(
            vocab,
            cache_dir=cache_dir,
            force_refresh=args.force
        )
        if ok:
            success.append(vocab)
        else:
            failed.append(vocab)

    logger.info("=" * 50)
    logger.info("SUMMARY")

    if success:
        logger.info(f"✓ Success ({len(success)}): {', '.join(success)}")

    if failed:
        logger.error(f"✗ Failed ({len(failed)}): {', '.join(failed)}")
        sys.exit(1)

    # cache size
    files = list(cache_dir.glob("*.json"))
    if files:
        total_size = sum(f.stat().st_size for f in files) / 1024
        logger.info(f"Total size: {total_size:.1f} KB ({len(files)} files)")


if __name__ == "__main__":
    main()
