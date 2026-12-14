"""Check dependency floors without installing packages or importing the application."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]


def version(value):
    match = re.fullmatch(r"[~^]?(\d+(?:\.\d+)*)(?:\.Final|\.RELEASE)?", value)
    if not match:
        raise ValueError(f"Expected a numeric release, got {value!r}")
    return tuple(map(int, match[1].split(".")))


def pins(path, package):
    text = (ROOT / path).read_text(encoding="utf-8")
    pattern = rf"^\s*{re.escape(package)}\s*==\s*([^\s#;]+)"
    return re.findall(pattern, text, re.MULTILINE | re.IGNORECASE)


class DependencySecurity(unittest.TestCase):
    def test_werkzeug_req_txt(self):
        values = pins("requirements.txt", "Werkzeug")
        self.assertTrue(values, "Missing Werkzeug req.txt")
        for value in values:
            self.assertGreaterEqual(version(value), version("0.16.1"))

    def test_markupsafe_req_txt(self):
        values = pins("requirements.txt", "MarkupSafe")
        self.assertTrue(values, "Missing MarkupSafe req.txt")
        for value in values:
            self.assertGreaterEqual(version(value), version("1.1.1"))

    def test_click_req_txt(self):
        values = pins("requirements.txt", "click")
        self.assertTrue(values, "Missing click req.txt")
        for value in values:
            self.assertGreaterEqual(version(value), version("7.1.2"))

    def test_itsdangerous_req_txt(self):
        values = pins("requirements.txt", "itsdangerous")
        self.assertTrue(values, "Missing itsdangerous req.txt")
        for value in values:
            self.assertGreaterEqual(version(value), version("1.1.0"))


if __name__ == "__main__":
    unittest.main()
