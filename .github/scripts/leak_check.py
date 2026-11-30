"""Fail the site build if it leaks local paths or record-level data.

Two checks:

1. Anywhere in the rendered site: absolute local paths (/Users/...).
2. In the outputs of rendered notebooks only (the stored cell outputs, not
   prose or code): content that looks like data records, such as rows of the
   census, CDR or cell-location data, or scraped article markup.

Check 2 is limited to notebook outputs so that pages such as the dataset
metadata pages, and code cells, can name columns like `cell_id` or `user_id`.

Usage: python .github/scripts/leak_check.py [SITE_DIR]   (default: _site)
"""

import re
import sys
from html.parser import HTMLParser
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]

# Anywhere on the site
SITE_PATTERNS = {
    "local path": re.compile(r"/Users/"),
}

# In notebook outputs only. The first four are the patterns the check has
# always used; the rest catch the same data when it is printed as a table.
OUTPUT_PATTERNS = {
    "census record (hh_id=)": re.compile(r"hh_id\s*="),
    "cell id": re.compile(r"cell_id"),
    "CDR record (user_id=)": re.compile(r"user_id\s*="),
    "scraped article markup": re.compile(r"nyasa-content"),
    "census table (hh_id column)": re.compile(r"\bhh_id\b"),
    "CDR table (user_id column)": re.compile(r"\buser_id\b"),
    "CDR cell column": re.compile(r"last calling cellid", re.IGNORECASE),
    "cell-location table (site_id column)": re.compile(r"\bsite_id\b"),
}


class OutputText(HTMLParser):
    """Collect the text inside Quarto cell-output elements."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.depth = 0  # >0 while inside a cell-output element
        self.chunks = []

    # Elements without an end tag must not change the nesting depth
    VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta",
            "source", "track", "wbr"}

    def handle_starttag(self, tag, attrs):
        if tag in self.VOID:
            return
        if self.depth:
            self.depth += 1
        elif "cell-output" in (dict(attrs).get("class") or ""):
            self.depth = 1

    def handle_endtag(self, tag):
        if self.depth:
            self.depth -= 1

    def handle_data(self, data):
        if self.depth:
            self.chunks.append(data)

    # Void elements (img, br, ...) have no end tag; don't count them.
    def handle_startendtag(self, tag, attrs):
        pass


def notebook_pages(site):
    """Rendered HTML pages that come from .ipynb files in the repo."""
    for nb in sorted(REPO.glob("**/*.ipynb")):
        rel = nb.relative_to(REPO)
        if any(part.startswith((".", "_")) for part in rel.parts):
            continue
        page = site / rel.with_suffix(".html")
        if page.exists():
            yield page


def main():
    site = Path(sys.argv[1] if len(sys.argv) > 1 else "_site")
    if not site.is_dir():
        sys.exit(f"Site folder not found: {site}")
    problems = []

    for f in sorted(site.rglob("*")):
        if f.is_file() and f.suffix in {".html", ".json", ".xml", ".js", ".css", ".txt"}:
            text = f.read_text(errors="ignore")
            for label, rx in SITE_PATTERNS.items():
                if rx.search(text):
                    problems.append(f"{f}: {label}")

    pages = list(notebook_pages(site))
    for page in pages:
        parser = OutputText()
        parser.feed(page.read_text(errors="ignore"))
        outputs = "\n".join(parser.chunks)
        for label, rx in OUTPUT_PATTERNS.items():
            if rx.search(outputs):
                problems.append(f"{page}: {label} in a notebook output")

    if problems:
        for p in problems:
            print(f"::error::{p}")
        print(f"Leak check failed: {len(problems)} problem(s).")
        sys.exit(1)
    print(f"Leak check passed ({len(pages)} notebook pages scanned for record-like outputs).")


if __name__ == "__main__":
    main()
