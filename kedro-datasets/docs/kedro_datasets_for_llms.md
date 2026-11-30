# Kedro-Datasets for LLMs

This page is a single-file cheatsheet for LLMs and coding agents. It covers what an agent needs to pick, install, and configure a Kedro-Datasets dataset in one pass, and links to the API reference for everything else. Each dataset's API page lists its arguments and has YAML and Python examples; this page does not repeat them.

<!-- vale Kedro.headings = NO -->

## Fetch documentation as Markdown

<!-- vale Kedro.headings = YES -->

Use [`llms.txt`](llms.txt) as the machine-readable index of these docs. It lists every dataset page with a one-line description. Then fetch documentation in one of these forms:

- **Markdown copy of a page:** take the URL of the page you fetched, remove the trailing `/`, and append `.md`. For example, `.../api/kedro_datasets/pandas.CSVDataset/` becomes `.../api/kedro_datasets/pandas.CSVDataset.md`. Every page also links its Markdown copy in its `<head>`, with `rel="alternate"` and `type="text/markdown"`. Build the URL from the page you are on, not from its `rel="canonical"` link: the canonical link always points to the `stable` version.
- **Content negotiation:** send `Accept: text/markdown, text/html;q=0.9` with a request for any page. Keep the `text/html` fallback: pages over 2 MB return HTTP 406 instead of Markdown when it is missing.
- **Everything in one file:** fetch [`llms-full.txt`](llms-full.txt) for every page of these docs in one request.

Kedro itself has its own [`llms.txt`](https://docs.kedro.org/en/stable/llms.txt) and [Kedro for LLMs](https://docs.kedro.org/en/stable/getting-started/kedro_for_llms/) cheatsheet, which cover pipelines, nodes, configuration, and the Data Catalog in general.

## What Kedro-Datasets is

Kedro-Datasets is the package of dataset classes that the Kedro [Data Catalog](https://docs.kedro.org/en/stable/catalog-data/data_catalog/) uses to load and save data. Each class extends `kedro.io.AbstractDataset` and wraps one library and format, such as pandas and CSV, or Spark and Delta tables. Kedro does not ship these classes itself: install `kedro-datasets` alongside `kedro`.

There are two packages in the same distribution:

| Package                       | Contents                                                                                       | Stability                                                            |
| ----------------------------- | ---------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| `kedro_datasets`              | [Core datasets](index.md), maintained by the Kedro team                                        | Follows semantic versioning                                          |
| `kedro_datasets_experimental` | [Experimental datasets](api/kedro_datasets_experimental/index.md), mostly community-contributed | May change or be removed in any release, without a deprecation cycle |

## Install

Install only the dependencies for the datasets a project uses. The extras follow the pattern `<group>-<class name in lowercase>`, and `<group>` alone installs a whole group:

```bash
pip install "kedro-datasets[pandas-csvdataset]"          # one dataset
pip install "kedro-datasets[pandas-csvdataset,pandas-parquetdataset]"
pip install "kedro-datasets[pandas]"                     # every pandas dataset
pip install "kedro-datasets[netcdf-netcdfdataset]"       # experimental datasets use the same pattern
```

Spark datasets are the exception: `spark-<dataset>` extras do not install PySpark, because Databricks and EMR provide their own. Add `spark-local` for a local Spark installation, or install `kedro-datasets[spark]`, which adds `spark-local` and `spark-s3`.

## Configure a dataset in the catalog

`type` names the dataset class. For core datasets, Kedro adds the `kedro_datasets.` prefix, so use the short form `<group>.<Class>`. Experimental datasets need the full path, starting with `kedro_datasets_experimental.`.

```yaml
# conf/base/catalog.yml
companies:
  type: pandas.CSVDataset
  filepath: data/01_raw/companies.csv

model_input_table:
  type: pandas.ParquetDataset
  filepath: s3://my-bucket/data/03_primary/model_input_table.parquet
  credentials: dev_s3          # a top-level key in conf/local/credentials.yml
  save_args:
    index: false

regressor:
  type: pickle.PickleDataset
  filepath: data/06_models/regressor.pickle
  versioned: true              # saves to <filepath>/<timestamp>/regressor.pickle

climate:
  type: kedro_datasets_experimental.netcdf.NetCDFDataset
  filepath: data/01_raw/climate.nc
```

Most file-based datasets accept the same arguments. Check each dataset's API page, because some datasets have a different set:

| Argument                   | Purpose                                                                                                                                          |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `filepath`                 | Path to the data. A protocol prefix, such as `s3://`, `gs://` or `abfs://`, selects the [`fsspec`](https://filesystem-spec.readthedocs.io/) filesystem. With no prefix, the path is local. |
| `load_args`, `save_args`   | Keyword arguments passed to the underlying library's read and write functions, for example `pandas.read_csv` and `DataFrame.to_csv`.            |
| `credentials`              | Credentials for the filesystem or service. In YAML, give the name of a key in `credentials.yml`, not the secret itself.                         |
| `fs_args`                  | Arguments for the `fsspec` filesystem constructor. `open_args_load` and `open_args_save` go to the filesystem's `open()` call.                   |
| `versioned` (YAML only)    | `true` saves each run to a new timestamped path and loads the latest version. Versioned datasets take a `version` argument in Python instead.   |
| `metadata`                 | Free-form metadata. Kedro ignores it; plugins such as Kedro-Viz read it.                                                                         |

Database and service datasets take connection details instead of `filepath`. For example, `pandas.SQLTableDataset` takes `table_name` and a `credentials` entry with a `con` connection string. To load or save a folder of files with one dataset type, use [`partitions.PartitionedDataset`](api/kedro_datasets/partitions.PartitionedDataset.md), which takes `path` and an inner `dataset` instead of `filepath`.

The [Kedro catalog JSON schema](https://github.com/kedro-org/kedro-plugins/tree/main/kedro-datasets/static/jsonschema) lists the arguments of every core dataset, and editors can use it to validate `catalog.yml`.

## Use a dataset from Python

Every dataset can run on its own, without a Kedro project. Import the class from its group and use keyword arguments:

```python
import pandas as pd
from kedro_datasets.pandas import CSVDataset

dataset = CSVDataset(filepath="data/01_raw/companies.csv", save_args={"index": False})
dataset.save(pd.DataFrame({"id": [1, 2], "name": ["a", "b"]}))
df = dataset.load()
```

Inside a project, load datasets through the catalog instead, for example `catalog.load("companies")` in a notebook or a `kedro ipython` session.

## Choose a dataset

| Data                                                  | Datasets                                                                                                                                                                             |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Tabular files with pandas                             | `pandas.CSVDataset`, `pandas.ParquetDataset`, `pandas.ExcelDataset`, `pandas.JSONDataset`, `pandas.FeatherDataset`, `pandas.HDFDataset`, `pandas.XMLDataset`, `pandas.GenericDataset` |
| Tabular files with polars                             | `polars.CSVDataset`, `polars.EagerPolarsDataset` (loads a `DataFrame`), `polars.LazyPolarsDataset` (loads a `LazyFrame`)                                                             |
| Spark                                                 | `spark.SparkDataset`, `spark.SparkDatasetV2` (Spark Connect and Databricks Connect), `spark.SparkHiveDataset`, `spark.SparkJDBCDataset`, `spark.DeltaTableDataset`, `spark.SparkStreamingDataset` |
| SQL databases                                         | `pandas.SQLTableDataset`, `pandas.SQLQueryDataset` (load only), `ibis.TableDataset`                                                                                                  |
| Cloud warehouses and tables                           | `pandas.GBQTableDataset`, `pandas.GBQQueryDataset` (load only), `spark.GBQQueryDataset` (load only), `snowflake.SnowparkTableDataset`, `databricks.ManagedTableDataset`, `pandas.DeltaTableDataset` |
| Python objects and models                             | `pickle.PickleDataset`, `tensorflow.TensorFlowModelDataset`                                                                                                                          |
| Configuration and text                                | `json.JSONDataset`, `yaml.YAMLDataset`, `text.TextDataset`                                                                                                                           |
| Plots and images                                      | `matplotlib.MatplotlibDataset`, `plotly.PlotlyDataset`, `plotly.JSONDataset`, `plotly.HTMLDataset`, `holoviews.HoloviewsWriter`, `pillow.ImageDataset`                               |
| Many files in a folder                                | `partitions.PartitionedDataset`, `partitions.IncrementalDataset` (loads only partitions added since the last checkpoint)                                                              |
| Hugging Face                                          | `huggingface.HFDataset` (Hub datasets), `huggingface.ArrowDataset`, `huggingface.ParquetDataset`, `huggingface.CSVDataset`, `huggingface.JSONDataset`, `huggingface.HFTransformerPipelineDataset` |
| LLM clients (load only)                               | `langchain.ChatOpenAIDataset`, `langchain.ChatAnthropicDataset`, `langchain.ChatCohereDataset`, `langchain.OpenAIEmbeddingsDataset`                                                  |

[`llms.txt`](llms.txt) lists every dataset, including the experimental ones, such as vector stores, prompt and trace datasets for Langfuse and Opik, PDF, video, and NetCDF.

## Rules agents often get wrong

- **Spelling:** class names end in `Dataset`, with a lowercase `s`. `CSVDataSet` was renamed in Kedro-Datasets 2.0 and no longer exists.
- **Experimental paths:** `type: netcdf.NetCDFDataset` fails. Write `type: kedro_datasets_experimental.netcdf.NetCDFDataset`.
- **Same class name, different group:** `pandas.CSVDataset`, `polars.CSVDataset`, `dask.CSVDataset`, and `huggingface.CSVDataset` return different object types. Pick the group that matches the library the node expects.
- **Read-only and write-only datasets:** query datasets, such as `pandas.SQLQueryDataset` and `pandas.GBQQueryDataset`, and LangChain model datasets only load. `plotly.HTMLDataset`, `matplotlib.MatplotlibDataset`, and `holoviews.HoloviewsWriter` only save.
- **Credentials:** never put secrets in `catalog.yml`. Reference a key from `conf/local/credentials.yml`, which is not committed.
- **Versioning:** turn it on with `versioned: true` in YAML. Do not set `version` in YAML: Kedro reserves the key and removes it. HTTP(S) paths do not support versioning.
- **`pandas.CSVDataset` and the index:** it saves with `index=False` by default. To keep the index, set `save_args: {index: true}` and `load_args: {index_col: 0}`.
- **Custom datasets:** if no dataset fits, write one that extends `AbstractDataset`, following [the Kedro guide to custom datasets](https://docs.kedro.org/en/stable/extend/how_to_create_a_custom_dataset/).

## Top errors and fixes

| Error                                                                                                        | Cause                                                                                                  | Fix                                                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DatasetError: An exception occurred when parsing config for dataset '<name>': Class '<type>' not found, is this a typo?` | The `type` is misspelled, an experimental dataset is missing its `kedro_datasets_experimental.` prefix, or `kedro-datasets` is not installed. | Check the class name against [`llms.txt`](llms.txt), use the full path for experimental datasets, and install `kedro-datasets`.                                       |
| `... Please see the documentation on how to install relevant dependencies for kedro_datasets.<group>.<Class>` | The class exists, but the libraries it imports are not installed.                                       | Install the dataset's extra, for example `pip install "kedro-datasets[pandas-parquetdataset]"`.                                                                        |
| `DatasetError: ... Dataset '<name>' must only contain arguments valid for the constructor of '<class>'.`     | The catalog entry has a key the class does not accept, such as `path` instead of `filepath`.            | Compare the entry with the constructor arguments on the dataset's API page. Library options go inside `load_args` or `save_args`.                                     |
| `DatasetError: Save path '<path>' for <dataset> must not exist if versioning is enabled.`                    | A versioned dataset was saved twice with the same save version.                                          | Let Kedro generate the save version, or remove the existing version folder.                                                                                            |
| `DatasetError: Cannot save versioned dataset '<file>' to '<folder>' because a file with the same name already exists in the directory.` | Versioning was turned on for a dataset that was already saved without it.                               | Remove the old file, or move it into a versioned subfolder.                                                                                                            |
| `VersionNotFoundError: Did not find any versions for <dataset>`                                              | A versioned dataset was loaded before any version was saved, or the process cannot list the folder.     | Save the dataset first, check the `filepath`, and check permissions on the storage.                                                                                    |
| `DatasetError: 'save' is not supported on SQLQueryDataset`                                                   | A node output points to a load-only dataset.                                                             | Save to a writable dataset instead, such as `pandas.SQLTableDataset`.                                                                                                  |

## Where to go next

- [Core datasets](index.md): every dataset in `kedro_datasets`, with a one-line description.
- [Experimental datasets](api/kedro_datasets_experimental/index.md): every dataset in `kedro_datasets_experimental`.
- [The Kedro Data Catalog](https://docs.kedro.org/en/stable/catalog-data/data_catalog/): how the catalog, dataset factories, and credentials work.
- [Kedro for LLMs](https://docs.kedro.org/en/stable/getting-started/kedro_for_llms/): the Kedro cheatsheet for agents.
- [`llms.txt`](llms.txt): the machine-readable index of these docs.
