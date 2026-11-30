# Notebook style guide: Big Data Analytics with Python

Every course notebook uses the same building blocks so participants always know where to look.
Replace the `{…}` parts. The header is HTML + markdown (not an image): it renders in VS Code,
JupyterLab and the Quarto website; GitHub's preview drops the colours but keeps the text.

Colours (same as the slides): navy `#14213D`, teal `#1F7A75`, orange `#F2A65A`, light teal `#D7E6E4`.

Order of cells in every notebook:

1. Banner, title and summary table (one markdown cell)
2. Python imports (one code cell)
3. `## 0. Setup and Configuration` (markdown), with directories and files, then global variables
4. Numbered content sections `## 1.`, `## 2.`, …
5. Summary and next notebook

## 1. Banner (first markdown cell)

Only the module and time chips change between notebooks. Only the location/dates line changes
between iterations (one find-and-replace across the repo).

```html
<div style="background: linear-gradient(90deg, #14213D 0%, #1F4E5F 60%, #1F7A75 100%); color: #F7F6F2; padding: 18px 24px; border-radius: 10px; font-family: Inter, 'Segoe UI', Arial, sans-serif;">
  <div style="font-size: 13px; font-weight: 700; letter-spacing: 0.14em; color: #F2A65A;">BIG DATA ANALYTICS WITH PYTHON</div>
  <div style="font-size: 14px; color: #C9D3E3; margin-top: 4px;">ENSEA, Abidjan, Côte d’Ivoire · 30 November – 4 December 2026</div>
  <div style="margin-top: 12px;">
    <span style="background: #F2A65A; color: #14213D; font-weight: 700; font-size: 13px; padding: 4px 10px; border-radius: 12px;">Module {N} · {Module name}</span>
    <span style="background: #D7E6E4; color: #14213D; font-weight: 600; font-size: 13px; padding: 4px 10px; border-radius: 12px; margin-left: 6px;">⏱ about {N} minutes</span>
  </div>
</div>
```

## 2. Title and summary table (same cell, under the banner)

The title stays a normal `#` heading so it appears in VS Code's outline and as the website page title.

```markdown
# {Notebook title}

| | |
|:--|:--|
| **Objective** | {One sentence: what this notebook is for} |
| **You will** | {Skill 1} · {Skill 2} · {Skill 3} |
| **Data** | `data/raw/{file}` ({size}, USB drive) |
| **Core packages** | `{package}` · `{package}` |

---
```

Leave out: kernel (always `bda`), day/session numbers (change every iteration), "builds on".

## 3. Python imports (first code cell)

All imports in one cell, before the Setup section. Order: standard library, then third-party,
then local modules. Group them with short `#` labels saying what each group is for. Notebook-wide
display or warning settings go at the end of this cell.

```python
# Core
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

# Spark
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

pd.set_option("display.max_columns", 50)
```

## 4. Setup and Configuration

A markdown heading `## 0. Setup and Configuration`, then two subsections, each a markdown
heading followed by one code cell.

### 4a. `### Working Directory and Input Files`

- Folders are constants named `DIR_…`; files are constants named `FILE_…`. Both in UPPER CASE.
- Build every path with `pathlib.Path`, starting from the notebook's own folder
  (`Path.cwd()`). Notebooks sit in `notebooks/NN-slug/`, so the course folder is
  `Path.cwd().parents[1]`. Never use absolute paths or plain strings for paths.
- Group related paths under banner comments. Put outputs in their own `DIR_…` constant.

```python
# ============================================================
# BASE WORKING DIRECTORIES
# ============================================================
DIR_COURSE = Path.cwd().parents[1]
DIR_DATA = DIR_COURSE / "data" / "raw"
DIR_OUTPUTS = DIR_COURSE / "data" / "outputs"

# ============================================================
# INPUT FILES
# ============================================================
# Synthetic call detail records (folder of ~10,000 CSV files)
DIR_CDRS = DIR_DATA / "synthetic-cdrs"

# Cell tower locations
FILE_CELL_LOCS = DIR_DATA / "synthetic-cell-locs.csv"
```

### 4b. `### Global Variables for Processing`

Values used repeatedly (column names, parameters, settings) are UPPER CASE constants, grouped
under banner comments. Put units in the name where it helps (`_M` for metres, `_GB` for gigabytes).
A short `print` summary of key parameters is welcome.

```python
# ============================================================
# COLUMN NAMES
# ============================================================
COL_USER_ID = "user_id"
COL_CELL_ID = "cell_id"
COL_TIMESTAMP = "call_datetime"

# ============================================================
# SPARK SETTINGS
# ============================================================
SPARK_APP_NAME = "bda-hello-spark"
SPARK_DRIVER_MEMORY = "4g"
```

Helper functions used across the notebook go after this subsection, still under Setup.

## 5. Body conventions

- Sections: `## 1. {Section name}`, `## 2. …` (Setup is section 0)
- Tip: `> 💡 **Tip:** …`
- Warning: `> ⚠️ **Watch out:** …`
- Expected output: `> ✅ **Check:** you should see …`
- Exercise: `### ✏️ Exercise {N}: {short title}`
- Comment blocks in code cells: a `# ====` rule, the title in UPPER CASE, another `# ====` rule
  (60 `=` characters, the same length on both lines):

```python
# ============================================================
# READ THE CSV WITH SPARK
# ============================================================
```

- No Quarto callouts or custom CSS classes (they don't render in VS Code or on GitHub).
- Colab badge only on notebooks that use small or online data.

## 6. Closing cell

```markdown
## Summary

- {Key point 1}
- {Key point 2}
- {Key point 3}

**Next:** [{Next notebook title}]({next-notebook}.ipynb)
```
