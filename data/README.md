# Datasets

The datasets are not stored in this repository. See the **[Course datasets](https://worldbank.github.io/BDA-with-Python/docs/guides/datasets.html)**
page on the course website for where to get them (USB drive on Day 1), how to copy them, and a
description of each file and its columns.

Copy the files into this folder at the paths below. The notebooks use paths relative to their own
folder (`../../data/...`), so they work once the files are here.

| Path | Used in |
|:--|:--|
| `data/raw/synthetic-cdrs/` (folder) | 02 `intro-to-parallelism-in-python`, 05 `hello-spark` |
| `data/raw/synthetic-cell-locs.csv` | 05 `hello-spark` |
| `data/raw/activity_log_raw.csv` | 02 `intro-to-parallelism-in-python`, 05 `hello-spark`, 05 `introducing-spark-apis`, 06 `spark-structured-apis`, 06 `working-with-spark-dataframes` |
| `data/raw/hh-data-ml.csv` | 06 `dataset-description-hh-data` |
| `data/raw/hh_data.txt` | 05 `introducing-spark-apis`, 06 `working-with-spark-dataframes` |
| `data/raw/word_count_files/` (folder of plain-text files) | 05 `introducing-spark-apis` |
| `data/raw/city.list.json` | 03 `intro-to-apis`, 06 `spark-structured-apis`, 06 `working-with-spark-dataframes` |
| `data/raw/ISO-country-list.csv` | 03 `wiki-pages` |
| `data/kaggle-expedia-train.csv` | 07 `ml-with-large-datasets` |
| `data/sample_svm_data.txt` | 07 `ml-with-large-datasets` |

Smaller datasets are in the [course datasets folder](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing).
`city.list.json` comes from the [OpenWeather bulk download](https://bulk.openweathermap.org/sample/city.list.json.gz),
`kaggle-expedia-train.csv` from [Kaggle: Expedia Hotel Recommendations](https://www.kaggle.com/c/expedia-hotel-recommendations/data)
(`train.csv`), and `sample_svm_data.txt` from the [Apache Spark repository](https://github.com/apache/spark/tree/master/data/mllib).

Some notebooks also write output here, for example `data/raw/many-csv-files/` and `data/wiki-downloads/`.
Everything in `data/` except this README is ignored by git.
