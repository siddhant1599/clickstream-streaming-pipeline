import tempfile
from pathlib import Path
import unittest

from snippets import process


class SnippetsTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.source = self.root / "src" / "File.java"
        self.source.parent.mkdir()
        self.source.write_text("// outside\n// region example\n    int n = 1;\n// endregion\n")
        self.doc = self.root / "tutorial" / "docs" / "example.md"
        self.doc.parent.mkdir(parents=True)
        self.doc.write_text("# Example\n\n<!-- snippet: src/File.java#example -->\n<!-- /snippet -->\n")

    def test_rewrites_with_relative_url_and_verbatim_code(self):
        self.assertEqual(process(self.root), [])
        self.assertIn(
            "[Open File.java on GitHub (lines 3-3)](../../src/File.java#L3-L3)\n\n"
            + "\x60\x60\x60java\n    int n = 1;\n\x60\x60\x60",
            self.doc.read_text(),
        )
        self.assertEqual(process(self.root, check=True), [])

    def test_detects_stale_source_and_does_not_rewrite_in_check_mode(self):
        self.assertEqual(process(self.root), [])
        original = self.doc.read_text()
        self.source.write_text(self.source.read_text().replace("n = 1", "n = 2"))
        self.assertIn("stale snippet", process(self.root, check=True)[0])
        self.assertEqual(self.doc.read_text(), original)

    def test_detects_region_that_moved(self):
        self.assertEqual(process(self.root), [])
        self.source.write_text("\n" + self.source.read_text())
        self.assertIn("stale snippet", process(self.root, check=True)[0])
        self.assertEqual(process(self.root), [])
        self.assertIn("#L4-L4", self.doc.read_text())

    def test_detects_missing_region(self):
        self.doc.write_text(self.doc.read_text().replace("#example", "#missing"))
        self.assertIn("region 'missing' missing", process(self.root, check=True)[0])

    def test_detects_wrong_but_in_bounds_line_range(self):
        self.assertEqual(process(self.root), [])
        self.doc.write_text(self.doc.read_text().replace("#L3-L3", "#L2-L3"))
        self.assertIn("stale snippet or line range", process(self.root, check=True)[0])

    def test_detects_missing_link_target_in_non_snippet_doc(self):
        self.assertEqual(process(self.root), [])
        readme = self.root / "README.md"
        readme.write_text("[missing](./missing.md)\n")
        self.assertIn("missing link target", process(self.root, check=True)[0])

    def test_ignores_markdown_examples_in_fenced_code(self):
        self.assertEqual(process(self.root), [])
        (self.root / "README.md").write_text("\x60\x60\x60md\n[example](./not-a-link.md)\n\x60\x60\x60\n")
        self.assertEqual(process(self.root, check=True), [])

    def test_detects_missing_closing_marker(self):
        self.doc.write_text(self.doc.read_text().replace("<!-- /snippet -->\n", ""))
        self.assertIn("missing closing snippet marker", process(self.root, check=True)[0])
