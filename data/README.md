# Datasets

> [!IMPORTANT]
> **Download the data on Day 1.** Some datasets are large. Please download them on Monday
> 30 November, the first day of the course, so you're ready for the hands-on sessions from Tuesday
> onwards. If the internet connection is slow, ask the instructors: the large datasets are also
> available on a USB drive.

The datasets are too large for the repository, so this folder is empty apart from this file. The
notebooks use paths relative to their own folder (`../../data/...`), so they work once the files are
in place.

## How to get the data

1. Download the files from the **[course data folder (Google Drive)](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing)**.
2. Place each file at the path shown in the table below, inside the `data/` folder of your copy of
   the course (for example `C:\bda\data\raw\hh_data.txt` or `~/bda/data/raw/hh_data.txt`).
   Create the `raw` folder if it doesn't exist.
3. A few files come from other sources (OpenWeather, Kaggle, Apache Spark); follow the links in the
   table for those.

| Path | Used in | Source |
|:--|:--|:--|
| `data/raw/hh_data.txt` | 05 `introducing-spark-apis`, 06 `working-with-spark-dataframes` | [Course data folder](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing) |
| `data/raw/hh-data-ml.csv` | 06 `dataset-description-hh-data` | [Course data folder](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing) |
| `data/raw/activity_log_raw.csv` | 02 `intro-to-parallelism-in-python`, 05 `hello-spark`, 05 `introducing-spark-apis`, 06 `spark-structured-apis`, 06 `working-with-spark-dataframes` | [Course data folder](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing) |
| `data/raw/synthetic-cdrs/` | 02 `intro-to-parallelism-in-python`, 05 `hello-spark` | [Course data folder](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing) |
| `data/raw/synthetic-cell-locs.csv` | 05 `hello-spark` | [Course data folder](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing) |
| `data/raw/word_count_files/` | 05 `introducing-spark-apis` | [Course data folder](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing) (any folder of plain-text files works) |
| `data/raw/city.list.json` | 03 `intro-to-apis`, 06 `spark-structured-apis`, 06 `working-with-spark-dataframes` | [OpenWeather bulk download](https://bulk.openweathermap.org/sample/city.list.json.gz) (unzip it) |
| `data/raw/ISO-country-list.csv` | 03 `wiki-pages` | [Course data folder](https://drive.google.com/drive/folders/1oolW87hBkZRFBR64pEygC_urCtD1FiPP?usp=sharing) |
| `data/kaggle-expedia-train.csv` | 07 `ml-with-large-datasets` | [Kaggle: Expedia Hotel Recommendations](https://www.kaggle.com/c/expedia-hotel-recommendations/data) (`train.csv`) |
| `data/sample_svm_data.txt` | 07 `ml-with-large-datasets` | [Apache Spark repository](https://github.com/apache/spark/tree/master/data/mllib) |

Some notebooks also write output here, for example `data/raw/many-csv-files/` and `data/wiki-downloads/`.
Everything in `data/` except this README is ignored by git.
