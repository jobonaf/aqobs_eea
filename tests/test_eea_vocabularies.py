import json
import sys
import tempfile
import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from eea_vocabularies import EEAVocabularies, clean_samplingpoint_id  # noqa: E402


class NormalizeSamplingPointIdTests(unittest.TestCase):
    def test_missing_values_return_none(self):
        self.assertIsNone(clean_samplingpoint_id(None))
        self.assertIsNone(clean_samplingpoint_id(float("nan")))
        self.assertIsNone(clean_samplingpoint_id("   "))

    def test_removes_prefix_and_suffix(self):
        self.assertEqual(clean_samplingpoint_id("IT/SPO/IT123A_1"), "IT123A")

    def test_keeps_unmatched_identifier_core(self):
        self.assertEqual(clean_samplingpoint_id("station_01"), "station")


class EEAVocabulariesTests(unittest.TestCase):
    def test_loads_labels_and_notations_from_json_cache(self):
        payload = {
            "results": [
                {
                    "notation": "8",
                    "prefLabel": {"en": "Nitrogen dioxide", "it": "Biossido di azoto"},
                },
                {"id": "9", "label": "Particulate matter"},
                {"notation": "10", "prefLabel": "   "},
            ]
        }

        with tempfile.TemporaryDirectory() as tmp:
            cache_dir = Path(tmp)
            (cache_dir / "pollutant.json").write_text(json.dumps(payload), encoding="utf-8")
            vocabularies = EEAVocabularies(cache_dir=cache_dir, auto_load=False)

            self.assertTrue(vocabularies.load_vocabulary("pollutant"))
            self.assertEqual(
                vocabularies.get_label_mapping("pollutant"),
                {"8": "Nitrogen dioxide", "9": "Particulate matter"},
            )
            self.assertEqual(
                vocabularies.get_notation_mapping("pollutant"), {"8": "8", "10": "10"}
            )
            self.assertEqual(vocabularies.get_name("pollutant", 8), "Nitrogen dioxide")
            self.assertEqual(vocabularies.summarize(), {"pollutant": 2})

    def test_missing_or_invalid_cache_does_not_raise(self):
        with tempfile.TemporaryDirectory() as tmp:
            cache_dir = Path(tmp)
            vocabularies = EEAVocabularies(cache_dir=cache_dir, auto_load=False)
            self.assertFalse(vocabularies.load_vocabulary("missing"))

            (cache_dir / "broken.json").write_text("{not json", encoding="utf-8")
            self.assertFalse(vocabularies.load_vocabulary("broken"))


if __name__ == "__main__":
    unittest.main()
