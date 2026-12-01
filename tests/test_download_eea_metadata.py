import io
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

from download_eea_metadata import extract_csv_from_zip  # noqa: E402


def make_zip(files):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return buffer.getvalue()


class ExtractCsvFromZipTests(unittest.TestCase):
    def test_extracts_expected_csv_case_insensitively(self):
        archive = make_zip(
            {
                "other.csv": "wrong,data\n",
                "folder/DataExtract.csv": "station,value\nA,1\n",
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "stations.csv"
            result = extract_csv_from_zip(archive, output, "dataextract.csv")
            self.assertEqual(result, output)
            self.assertEqual(output.read_text(encoding="utf-8"), "station,value\nA,1\n")

    def test_falls_back_to_first_csv_when_expected_name_is_absent(self):
        archive = make_zip({"readme.txt": "info", "data.csv": "a,b\n1,2\n"})
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "data.csv"
            extract_csv_from_zip(archive, output, "not-present.csv")
            self.assertEqual(output.read_text(encoding="utf-8"), "a,b\n1,2\n")

    def test_rejects_archive_without_csv(self):
        archive = make_zip({"readme.txt": "info"})
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(Exception, "No CSV files found"):
                extract_csv_from_zip(archive, Path(tmp) / "data.csv")

    def test_rejects_invalid_zip(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, "not a valid ZIP"):
                extract_csv_from_zip(b"not a zip", Path(tmp) / "data.csv")


if __name__ == "__main__":
    unittest.main()
