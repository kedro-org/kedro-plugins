# Upcoming release
## Major features and improvements
- Added a `query` argument to `spark.SparkJDBCDataset` to load the result of a SQL query through Spark's JDBC `query` option instead of a whole table.
- Dropped support for Python 3.10 (EOL Oct 2026). Minimum supported version is now 3.11.
- Enabled `snowflake.SnowparkTableDataset` tests in CI on Python 3.12, 3.13 and 3.14, and updated the docs to remove the note that Python 3.12 is unsupported.
- Kedro-Datasets is now compatible with Python 3.15, except for `tensorflow.TensorFlowModelDataset`, `geopandas.GenericDataset`, `snowflake.SnowparkTableDataset`, and the experimental `chromadb.ChromaDBDataset`, `darts.DartsTorchModelDataset`, `feast.FeastDataset` and `opik` datasets. The experimental `faiss.FAISSVectorStoreDataset` is not yet available on Windows with Python 3.15, and the `ibis` datasets can't use the DuckDB backend on Python 3.15 yet.
- Added the following new **experimental** dataset:

| Type                      | Description                                                                  | Location                          |
|---------------------------|------------------------------------------------------------------------------|-----------------------------------|
| `api.PaginatedAPIDataset` | A read-only dataset that loads every page of a paginated HTTP(S) API lazily. | `kedro_datasets_experimental.api` |

## Breaking changes
- `partitions.IncrementalDataset.load()` now returns lazy partition load functions (`dict[str, Callable[[], Any]]`), matching `PartitionedDataset.load()`, rather than eagerly loaded data objects. Nodes consuming it must now call each function to get the data, e.g. `{k: f() for k, f in partitions.items()}`.

## Bug fixes and other changes
- Added a one-sentence `description:` to the frontmatter of every documentation page, so search engines and AI agents get a summary of what each page covers.
- Made the Kedro-Datasets documentation easier for AI agents to use: added an `llms.txt` index, a "Kedro-Datasets for LLMs" cheatsheet, a Markdown copy of every page, and an `llms-full.txt` bundle of all pages.
- Fixed `pandas.ExcelDataset.preview()` to support multiple loaded sheets by previewing the first loaded sheet.
- Fixed experimental `safetensors.SafetensorsDataset` failing to save on Windows by writing the serialised bytes through the open file handle.
- Added a pipeline regression test for saving `GeneratorVideo` outputs to `VideoDataset`. The underlying issue (#232) was fixed in Kedro 1.4.0.
- Fixed `polars.EagerPolarsDataset` failing to save and load Delta tables with `file_format: delta`.
- Fixed `snowflake.SnowparkTableDataset` reporting a table as missing when the existence check failed for another reason, such as a lost session or a suspended warehouse. Only Snowflake's "does not exist or not authorized" error now means the table is missing.

## Community contributions
- [AAKASH S S](https://github.com/aakash1552005)
- [Shizoqua](https://github.com/Shizoqua)
- [Dhruv Gupta](https://github.com/DG47)
- [Eric Del Orefice](https://github.com/ericdelorefice)


# Release 10.0.0
## Major features and improvements

- Added source-based generation and CI validation for the Kedro catalog JSON schema.
- Added support for configuring external Hive table locations in `spark.SparkHiveDataset` through `save_args.path`.
- Added standard Kedro versioning support to the experimental `netcdf.NetCDFDataset`, including local and remote (S3) files.

## Breaking changes

- `partitions.PartitionedDataset` now raises `DatasetError` when saving partition IDs with a leading separator (e.g. `"/2020/01"`); use relative IDs (e.g. `"2020/01"`) instead.

## Bug fixes and other changes

- Fixed `spark.SparkDatasetV2` resolving a stale version for versioned S3 datasets by bypassing the `s3fs` listing cache when globbing (`s3://`, `s3a://`, `s3n://`).
- Added `os.PathLike` filepath support for remaining datasets in `kedro-datasets` and `kedro-datasets-experimental`.
- Exposed `load` and `save` publicly for `spark.SparkDatasetV2`, `databricks.ManagedTableDataset`, and the experimental vector store datasets, consistent with other datasets.
- Added the missing `spark-gbqquerydataset` extra for `spark.GBQQueryDataset` and included it in `spark-all`.
- Fixed the API docs to list public members, including undocumented and inherited ones (such as `load` and `save`), instead of private members.
- Fixed Hugging Face `CSVDataset`, `JSONDataset` and `ParquetDataset` writing outside the dataset directory when saving a `DatasetDict` with unsafe split names.
- Fixed `matplotlib.MatplotlibDataset` writing outside the dataset directory; absolute plot names now raise `DatasetError`.
- Fixed `pandas.SQLTableDataset.preview()` ignoring the `schema` in `load_args`, which made it fail with `NoSuchTableError` or preview a same-named table from the default schema.
- Fixed `polars.EagerPolarsDataset` failing to load Excel files with the `calamine` engine (`fastexcel`). Since `calamine` is Polars' default Excel engine, this affects anyone with `fastexcel` installed, not just those who set the engine explicitly.
- Fixed `matplotlib.MatplotlibDataset` failing to save versioned datasets on Windows when `filepath` is an `os.PathLike`.
- Fixed `polars.CSVDataset` compatibility with Polars 2 when `rechunk` is passed in `load_args`.
- Updated YAML examples for experimental datasets in the docstrings and API documentation.

## Community contributions

- [akira-in-tech](https://github.com/akira-in-tech)
- [Tanmay Singh](https://github.com/tannnmayy)
- [Shizoqua](https://github.com/Shizoqua)
- [Dhruv Gupta](https://github.com/DG47)
- [AAKASH S S](https://github.com/aakash1552005)
- [JokeGbenro](https://github.com/JokeGbenro)
- [Mohamed Fouad](https://github.com/mohamd764)
- [Harkamal S](https://github.com/htoor2026)

# Release 9.6.0

## Major features and improvements

- Added `vectorstore_base.AbstractVectorStoreDataset` and `vectorstore_base.VectorStoreHandle`, backend-agnostic abstract base classes for vector store datasets.

* Added the following new **experimental** datasets:

| Type                                  | Description                                                                                                        | Location                               |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------ | -------------------------------------- |
| `weaviate.WeaviateVectorStoreDataset` | A dataset that loads a handle for adding, searching, and deleting entries in Weaviate vector database collections. | `kedro_datasets_experimental.weaviate` |
| `faiss.FAISSVectorStoreDataset`       | A dataset that loads a handle for adding, searching, and deleting entries in a FAISS vector store.                 | `kedro_datasets_experimental.faiss`    |
| `feast.FeastDataset`                  | A dataset that handles storing and retrieving features from [Feast](https://feast.dev/).                           | `kedro_datasets_experimental.feast`    |

## Breaking changes

- The minimum `pyspark` version for the `spark-base` and `spark-local` extras is now `3.3` — users still on `pyspark<3.3` must upgrade before using these extras.

## Breaking changes to experimental datasets

- Refactored `chromadb.ChromaDBDataset` to the `VectorStoreHandle` approach. `load_args`/`save_args` are removed; the extras group is renamed from `chromadb-chromadbdataset` to `chromadb-dataset`.

## Bug fixes and other changes

- Fixed `spark.SparkHiveDataset.exists()` failing on Spark Connect sessions (e.g. Databricks Connect V2) by replacing the JVM-only `_jsparkSession` call with the PySpark `Catalog.tableExists` API.
- Fixed `MLRunModel` so user-supplied `load_args` are now passed to `joblib.load()` (previously silently dropped). Added a deserialization warning to the docstring.
- Hardened `TensorFlowModelDataset`: `safe_mode=True` is now the default for `load_model()` to prevent arbitrary code execution from untrusted model files. Fixed a bug where `tf_device` was lost from `load_args` after the first load call.
- Added deserialization risk warnings to docstrings of datasets that can execute arbitrary code when loading untrusted files.
- Added support for supplying `SparkJDBCDataset` JDBC URLs through credentials.
- Added `os.PathLike` support for NetworkX datasets.
- Added `os.PathLike` support for `SVMLightDataset`.

## Community contributions

- [JokeGbenro](https://github.com/JokeGbenro)
- [samiat4911](https://github.com/samiat4911)
- [Shizoqua](https://github.com/Shizoqua)
- [Laurens Vijnck](https://github.com/lvijnck)

# Release 9.5.0

## Major features and improvements

- Added `send_individually` option to `APIDataset` to send list items as individual requests instead of batched arrays.

## Bug fixes and other changes

- Hardened experimental `pytorch.PyTorchDataset`: `weights_only=True` is now enforced by default on load to block arbitrary code execution from untrusted `.pt` files, user-supplied `load_args` and `save_args` are now correctly passed to `torch.load` and `torch.save` (previously silently dropped), and the misleading "pickle-safe" docstring was corrected.
- Fixed the `darts-torch-model-dataset` optional dependency to point at the real PyPI package `u8darts[all]`.
- Repaired `polars.PolarsDatabaseDataset` end-to-end and added a full test suite for it.
- Fixed `opik.TraceDataset` so `credentials.project_name` is now passed to `configure()` and persisted to Opik's session configuration.
- Added `os.PathLike` support for `Spark` datasets.
- Fixed `ibis.FileDataset` to support remote filepaths (e.g. `s3://`, `abfss://`, `hf://`) and added an `fs_args` argument to authenticate the filesystem used for version discovery.

## Community contributions

- [PragnyaKhandelwal](https://github.com/PragnyaKhandelwal)
- [Anton Nikishin](https://github.com/nikanton)
- [GDaamn](https://github.com/GDaamn)

# Release 9.4.0

## Major features and improvements

- Add Hugging Face datasets: `ArrowDataset`, `ParquetDataset`, `JSONDataset`, `CSVDataset`.
- Kedro-Datasets is now compatible with Python 3.14, except for `tensorflow.TensorFlowModelDataset` and `geopandas.GenericDataset`.
- Added credentials support to `ibis.FileDataset`.
- Added the following new **experimental** datasets:

| Type                     | Description                                      | Location                           |
| ------------------------ | ------------------------------------------------ | ---------------------------------- |
| `opik.EvaluationDataset` | A dataset for managing Opik evaluation datasets. | `kedro_datasets_experimental.opik` |

## Bug fixes and other changes

- Refactored shared validation and utility logic from the three Opik experimental datasets (`PromptDataset`, `EvaluationDataset`, `TraceDataset`) into a common `opik._common` module.
- Refactored shared validation and utility logic from the three Langfuse experimental datasets (`PromptDataset`, `EvaluationDataset`, `TraceDataset`) into a common `langfuse._common` module.
- Added `os.PathLike` support for `plotly`, `matplotlib` and `pandas` datasets.
- Added `checkpoint.filepath` validation for IncrementalDataset.
- Restructured the `README.md` file for Opik experimental datasets and added information on `opik.TraceDataset`.
- Bumped `opencv-python` to `~=4.13.0.92` so `experimental_test` resolves on Python 3.14 (the old `~=4.12.0.88` capped `numpy<2.3.0`, which has no Windows cp314 wheel).

## Breaking changes to experimental datasets

- Renamed dataset classes and shortened `pyproject.toml` extra names for `langfuse`, `opik`, and `langchain` experimental datasets. The redundant package-family prefix has been dropped:
  - Classes:
    - `langfuse.LangfusePromptDataset` → `langfuse.PromptDataset`
    - `langfuse.LangfuseTraceDataset` → `langfuse.TraceDataset`
    - `langfuse.LangfuseEvaluationDataset` → `langfuse.EvaluationDataset`
    - `opik.OpikPromptDataset` → `opik.PromptDataset`
    - `opik.OpikTraceDataset` → `opik.TraceDataset`
    - `langchain.LangChainPromptDataset` → `langchain.PromptDataset`
  - Extras:
    - `langfuse-langfusepromptdataset` → `langfuse-promptdataset`
    - `opik-opiktracedataset` → `opik-tracedataset`
    - `langchain-langchainpromptdataset` → `langchain-promptdataset`
    - etc.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Datascienceio](https://github.com/datascienceio)
- [Guillaume Tauzin](https://github.com/gtauzin)
- [iwhalen](https://github.com/iwhalen)
- [Sai Asish Y](https://github.com/SAY-5)
- [Kaushal Dhungel](https://github.com/Kaushal-Dhungel)
- [Anton Nikishin](https://github.com/nikanton)

# Release 9.3.0

## Major features and improvements

- Kedro-Datasets is now compatible with pandas 3.0.
- Added `ibis-materialize` and `ibis-singlestoredb` extras for the backends added in Ibis 12.0.
- Added "upsert" save mode to `ibis.TableDataset` (available on backends that support `MERGE INTO` since Ibis 12.0).
- Added the following new **experimental** datasets:

| Type                                 | Description                                          | Location                               |
| ------------------------------------ | ---------------------------------------------------- | -------------------------------------- |
| `langfuse.LangfuseEvaluationDataset` | A dataset for managing Langfuse evaluation datasets. | `kedro_datasets_experimental.langfuse` |

## Bug fixes and other changes

- Added `LangfuseTraceDataset` documentation to the Langfuse README and restructured the page with a table of contents.
- Fixed `databricks.ManagedTableDataset` upsert write mode failing with `[CONFIG_NOT_AVAILABLE]` on Databricks Spark Connect runtimes by replacing `spark.conf.set` variable substitution with direct f-string interpolation in the MERGE SQL statement.
- Fixed `ibis.TableDataset` `exists` method to account for `database` (i.e. the collection of tables, or schema).
- Relaxed all `gcsfs` upper-bound pins (previously capped below `2023.7`).
- Added `os.PathLike` support for the following dataset groups (`text`, `json`, `yaml`, `pickle`, `geopandas`, `polars`, `openXML`, `holoview`, `biosequence`, `email` and `geopandas`)
- Pinned delta-spark upper bound to 4.1
- Ensured partition paths remain within dataset directory
- Ensured matplotlib paths remain within dataset directory

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Priyanka](https://github.com/priya-gitTest)
- [Akumawavez](https://github.com/akumawavez)
- [Joris](https://github.com/jorisvane)
- [Bas-commits](https://github.com/Bas-commits)
- [oomenn](https://github.com/oomenn)
- [Celina](https://github.com/celinaczy)
- [Juanchodpg2](https://github.com/juanchodpg2)

# Release 9.2.0

## Major features and improvements

- Added `autogen` mode to `LangfuseTraceDataset` for tracing AutoGen agent conversations with OpenTelemetry integration.
- `api.APIDataset` now stores the response received from a `PUT` or `POST` request via the `response_dataset` parameter.
- Added `autogen` mode to `OpikTraceDataset` for tracing AutoGen agent conversations with OpenTelemetry integration.
- Added the following new **experimental** datasets:

| Type                          | Description                                                                      | Location                            |
| ----------------------------- | -------------------------------------------------------------------------------- | ----------------------------------- |
| `mlrun.MLRunAbstractDataset`  | A base dataset for MLRun integration, can be used directly for generic artifacts | `kedro_datasets_experimental.mlrun` |
| `mlrun.MLRunModel`            | A dataset for saving and loading ML models via MLRun with framework metadata     | `kedro_datasets_experimental.mlrun` |
| `mlrun.MLRunDataframeDataset` | A dataset for saving and loading pandas DataFrames as MLRun artifacts            | `kedro_datasets_experimental.mlrun` |
| `mlrun.MLRunResult`           | A dataset for logging scalar results and metrics to MLRun                        | `kedro_datasets_experimental.mlrun` |

## Bug fixes and other changes

- Fixed `ibis.TableDataset` `exists` method to account for `database` (i.e. the collection of tables, or schema).
- Experimental datasets `OpikTraceDataset` and `LangfuseTraceDataset` now receive `openai` credentials as `base_url` and `api_key`, instead of `openai_api_base` and `openai_api_key`.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Katerina Molchanova](https://github.com/rokatyy)

# Release 9.1.1

## Bug fixes and other changes

- Bump lxml version for xmldataset requirements if Python version is 3.13 and above.

# Release 9.1.0

## Major features and improvements

- Added support for Python 3.13.
- Added the following new datasets:

| Type                   | Description                                                                                               | Location               |
| ---------------------- | --------------------------------------------------------------------------------------------------------- | ---------------------- |
| `spark.SparkDatasetV2` | A Spark dataset with Spark Connect, Databricks Connect support, and automatic pandas-to-Spark conversion. | `kedro_datasets.spark` |

- Added the following new **experimental** datasets:

| Type                          | Description                                                                      | Location                               |
| ----------------------------- | -------------------------------------------------------------------------------- | -------------------------------------- |
| `chromadb.ChromaDBDataset`    | A dataset for loading and saving data to ChromaDB vector database collections.   | `kedro_datasets_experimental.chromadb` |
| `mlrun.MLRunAbstractDataset`  | A base dataset for MLRun integration, can be used directly for generic artifacts | `kedro_datasets_experimental.mlrun`    |
| `mlrun.MLRunModel`            | A dataset for saving and loading ML models via MLRun with framework metadata     | `kedro_datasets_experimental.mlrun`    |
| `mlrun.MLRunDataframeDataset` | A dataset for saving and loading pandas DataFrames as MLRun artifacts            | `kedro_datasets_experimental.mlrun`    |
| `mlrun.MLRunResult`           | A dataset for logging scalar results and metrics to MLRun                        | `kedro_datasets_experimental.mlrun`    |

## Bug fixes and other changes

- Updated `pandas.DeltaTableDataset` to be compatible with `deltalake` version 1.x.
- Fix `plotly.JSONDataset` encoding errors by defaulting thesave encoding to UTF-8.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Armand Masseau](https://github.com/armandmasseaugit)
- [SRIKAR-8-77](https://github.com/SRIKAR-8-77)

# Release 9.0.0

## Major features and improvements

- Removed the deprecated `MatplotlibWriter` datset. Matplotlib objects can now be handled using `MatplotlibDataset`.
- Group datasets documentation according to the dependencies to clean up the nav bar.
- Added `mode` save argument to `ibis.TableDataset`, supporting "append", "overwrite", "error"/"errorifexists", and "ignore" save modes. The deprecated `overwrite` save argument is mapped to `mode` for backward compatibility and will be removed in a future release. Specifying both `mode` and `overwrite` results in an error.
- Added credentials support to `ibis.TableDataset`.
- Added the following new datasets:

| Type                  | Description                                                                              | Location                 |
| --------------------- | ---------------------------------------------------------------------------------------- | ------------------------ |
| `openxml.PptxDataset` | A dataset for loading and saving .pptx files (Microsoft PowerPoint) using `python-pptx`. | `kedro_datasets.openxml` |

- Graduated the following **experimental** datasets to core:

| Type                                | Description                                            | Location                   |
| ----------------------------------- | ------------------------------------------------------ | -------------------------- |
| `langchain.ChatOpenAIDataset`       | A dataset for loading a ChatOpenAI LangChain model.    | `kedro_datasets.langchain` |
| `langchain.OpenAIEmbeddingsDataset` | A dataset for loading an OpenAIEmbeddings model.       | `kedro_datasets.langchain` |
| `langchain.ChatAnthropicDataset`    | A dataset for loading a ChatAnthropic LangChain model. | `kedro_datasets.langchain` |
| `langchain.ChatCohereDataset`       | A dataset for loading a ChatCohere LangChain model.    | `kedro_datasets.langchain` |

- Added the following new **experimental** datasets:

| Type                               | Description                                                                    | Location                                |
| ---------------------------------- | ------------------------------------------------------------------------------ | --------------------------------------- |
| `langfuse.LangfuseTraceDataset`    | A dataset to provide Langfuse tracing clients and callbacks.                   | `kedro_datasets_experimental.langfuse`  |
| `langchain.LangChainPromptDataset` | A dataset for loading LangChain prompts.                                       | `kedro_datasets_experimental.langchain` |
| `pypdf.PDFDataset`                 | A dataset to read PDF files and extract text using pypdf.                      | `kedro_datasets_experimental.pypdf`     |
| `langfuse.LangfusePromptDataset`   | A dataset for managing Langfuse prompts.                                       | `kedro_datasets_experimental.langfuse`  |
| `chromadb.ChromaDBDataset`         | A dataset for loading and saving data to ChromaDB vector database collections. | `kedro_datasets_experimental.chromadb`  |
| `opik.OpikPromptDataset`           | A dataset to provide Opik integration for handling prompts.                    | `kedro_datasets_experimental.opik`      |
| `opik.OpikTraceDataset`            | A dataset to provide Opik tracing clients and callbacks.                       | `kedro_datasets_experimental.opik`      |

## Bug fixes and other changes

- Add HTMLPreview type.
- Fixed `StudyDataset` to properly propagate a RDB password through the dataset's `credentials`.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Guillaume Tauzin](https://github.com/gtauzin)
- [gitgud5000](https://github.com/gitgud5000)

# Release 8.1.0

## Major features and improvements

- Added the following new experimental datasets:

| Type                           | Description                                                    | Location                             |
| ------------------------------ | -------------------------------------------------------------- | ------------------------------------ |
| `polars.PolarsDatabaseDataset` | A dataset to load and save data to a SQL backend using Polars. | `kedro_datasets_experimental.polars` |

## Bug fixes and other changes

- Added primary key constraint to BaseTable.
- Added save/load with `use_pyarrow=True` save_args for LazyPolarsDataset partitioned parquet files.
- Updated the json schema for Kedro 1.0.0.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Minura Punchihewa](https://github.com/MinuraPunchihewa)
- [gitgud5000](https://github.com/gitgud5000)

# Release 8.0.0

## Major features and improvements

- Migrated docs to mkdocs
- Make `kedro-datasets` compatible with Kedro 1.0.0.
- Added the following new datasets:

| Type                  | Description                                                                        | Location                 |
| --------------------- | ---------------------------------------------------------------------------------- | ------------------------ |
| `openxml.DocxDataset` | A dataset for loading and saving .docx files (Microsoft Word) using `python-docx`. | `kedro_datasets.openxml` |

## Bug fixes and other changes

- Fixed `PartitionedDataset` to reliably load newly created partitions, particularly with `ParallelRunner`, by ensuring `load()` always re-scans the filesystem .
- Add a parameter `encoding` inside the dataset `SQLQueryDataset` to choose the encoding format of the query.
- Corrected the `APIDataset` docstring to clarify that request parameters should be passed via `load_args`, not as top-level arguments.

## Breaking changes

- `kedro-datasets` now requires Kedro 1.0.0 or higher.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Paul Lemonnier](https://github.com/PaulLemonnier)
- [Seohyun Park](https://github.com/soyamimi)
- [Daniel Russell-Brain](https://github.com/killerfridge)

# Release 7.0.0

## Major features and improvements

- Added a parameter to enable/disable lazy saving for `PartitionedDataset`.
- Added `ibis-athena` and `ibis-databricks` extras for the backends added in Ibis 10.0.
- Renamed `MatplotlibWriter` to `MatplotlibDataset` for consistency with other dataset naming conventions. `MatplotlibWriter` is deprecated and will be removed in a future release.
- Added the following new **experimental** datasets:

| Type                           | Description                                                               | Location                             |
| ------------------------------ | ------------------------------------------------------------------------- | ------------------------------------ |
| `optuna.StudyDataset`          | A dataset for saving and loading Optuna studies.                          | `kedro_datasets_experimental.optuna` |
| `darts.DartsTorchModelDataset` | A dataset for securely saving and loading Darts Torch Forecasting Models. | `kedro_datasets_experimental.darts`  |

## Bug fixes and other changes

- Fixed `polars.CSVDataset` `save` method on Windows using `utf-8` as default encoding.
- Made `table_name` a keyword argument in the `ibis.FileDataset` implementation to be compatible with Ibis 10.0.
- Fixed how sessions are handled in the `snowflake.SnowflakeTableDataset` implementation.
- Fixed credentials handling in `pandas.GBQQueryDataset` and `pandas.GBQTableDataset`.

## Breaking changes

- Removed `tracking.MetricsDataset` and `tracking.JSONDataset`.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Szymon Cogiel](https://github.com/SzymonCogiel)
- [Abhishek Bhatia](https://github.com/abhi8893)
- [Guillaume Tauzin](https://github.com/gtauzin)

# Release 6.0.0

## Major features and improvements

- Supported passing `database` to `ibis.TableDataset` for load and save operations.
- Added functionality to save pandas DataFrames directly to Snowflake, facilitating seamless `.csv` ingestion.
- Added Python 3.9, 3.10 and 3.11 support for `snowflake.SnowflakeTableDataset`.
- Enabled connection sharing between `ibis.FileDataset` and `ibis.TableDataset` instances, thereby allowing nodes to save data loaded by one to the other (as long as they share the same connection configuration).
- Added the following new **experimental** datasets:

| Type                              | Description                                                                | Location                                  |
| --------------------------------- | -------------------------------------------------------------------------- | ----------------------------------------- |
| `databricks.ExternalTableDataset` | A dataset for accessing external tables in Databricks.                     | `kedro_datasets_experimental.databricks`  |
| `safetensors.SafetensorsDataset`  | A dataset for securely saving and loading files in the SafeTensors format. | `kedro_datasets_experimental.safetensors` |

## Bug fixes and other changes

- Delayed backend connection for `pandas.GBQTableDataset`. In practice, this means that a dataset's connection details aren't used (or validated) until the dataset is accessed. On the plus side, the cost of connection isn't incurred regardless of when or whether the dataset is used. Furthermore, this makes the dataset object serializable (e.g. for use with `ParallelRunner`), because the unserializable client isn't part of it.
- Removed the unused BigQuery client created in `pandas.GBQQueryDataset`. This makes the dataset object serializable (e.g. for use with `ParallelRunner`) by removing the unserializable object.
- Implemented Snowflake's [local testing framework](https://docs.snowflake.com/en/developer-guide/snowpark/python/testing-locally) for testing purposes.
- Improved the dependency management for Spark-based datasets by refactoring the Spark and Databricks utility functions used across the datasets.
- Added deprecation warning for `tracking.MetricsDataset` and `tracking.JSONDataset`.
- Moved `kedro-catalog` JSON schemas from Kedro core to `kedro-datasets`.

## Breaking changes

- Demoted `video.VideoDataset` from core to experimental dataset.
- Removed file handling capabilities from `ibis.TableDataset`. Use `ibis.FileDataset` to load and save files with an Ibis backend instead.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Thomas d'Hooghe](https://github.com/tdhooghe)
- [Minura Punchihewa](https://github.com/MinuraPunchihewa)
- [Mark Druffel](https://github.com/mark-druffel)
- [Chris Schopp](https://github.com/chrisschopp)

# Release 5.1.0

## Major features and improvements

- Added the following new core datasets:

| Type               | Description                                                   | Location              |
| ------------------ | ------------------------------------------------------------- | --------------------- |
| `ibis.FileDataset` | A dataset for loading and saving files using Ibis's backends. | `kedro_datasets.ibis` |

## Bug fixes and other changes

- Changed Ibis datasets to connect to an in-memory DuckDB database if connection configuration is not provided.

# Release 5.0.0

## Major features and improvements

- Removed support for Python 3.9.
- Added the following new **experimental** datasets:

| Type                          | Description                                                     | Location                              |
| ----------------------------- | --------------------------------------------------------------- | ------------------------------------- |
| `pytorch.PyTorchDataset`      | A dataset for securely saving and loading PyTorch models.       | `kedro_datasets_experimental.pytorch` |
| `prophet.ProphetModelDataset` | A dataset for Meta's Prophet model for time series forecasting. | `kedro_datasets_experimental.prophet` |

- Added the following new core datasets:

| Type                 | Description                                     | Location                |
| -------------------- | ----------------------------------------------- | ----------------------- |
| `plotly.HTMLDataset` | A dataset for saving a `plotly` figure as HTML. | `kedro_datasets.plotly` |

## Bug fixes and other changes

- Refactored all datasets to set `fs_args` defaults in the same way as `load_args` and `save_args` and not have hardcoded values in the save methods.
- Fixed bug related to loading/saving models from/to remote storage using `TensorFlowModelDataset`.
- Fixed deprecated load and save approaches of `GBQTableDataset` and `GBQQueryDataset` by invoking save and load directly over `pandas-gbq` lib.
- Fixed incorrect `pandas` optional dependency.

## Breaking changes

- Exposed `load` and `save` publicly for each dataset. This requires Kedro version 0.19.7 or higher.
- Replaced the `geopandas.GeoJSONDataset` with `geopandas.GenericDataset` to support parquet and feather file formats.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Brandon Meek](https://github.com/bpmeek)
- [yury-fedotov](https://github.com/yury-fedotov)
- [gitgud5000](https://github.com/gitgud5000)
- [janickspirig](https://github.com/janickspirig)
- [Galen Seilis](https://github.com/galenseilis)
- [Mariusz Wojakowski](https://github.com/mariusz89016)
- [harm-matthias-harms](https://github.com/harm-matthias-harms)
- [Felix Scherz](https://github.com/felixscherz)

# Release 4.1.0

## Major features and improvements

- Improved `partitions.PartitionedDataset` representation when printing.

## Bug fixes and other changes

- Updated `ibis.TableDataset` to make sure credentials are not printed in interactive environment.

## Breaking changes

## Community contributions

# Release 4.0.0

## Major features and improvements

- Added the following new **experimental** datasets:

| Type                                | Description                                               | Location                                |
| ----------------------------------- | --------------------------------------------------------- | --------------------------------------- |
| `langchain.ChatAnthropicDataset`    | A dataset for loading a ChatAnthropic langchain model.    | `kedro_datasets_experimental.langchain` |
| `langchain.ChatCohereDataset`       | A dataset for loading a ChatCohere langchain model.       | `kedro_datasets_experimental.langchain` |
| `langchain.OpenAIEmbeddingsDataset` | A dataset for loading a OpenAIEmbeddings langchain model. | `kedro_datasets_experimental.langchain` |
| `langchain.ChatOpenAIDataset`       | A dataset for loading a ChatOpenAI langchain model.       | `kedro_datasets_experimental.langchain` |
| `rioxarray.GeoTIFFDataset`          | A dataset for loading and saving geotiff raster data      | `kedro_datasets_experimental.rioxarray` |
| `netcdf.NetCDFDataset`              | A dataset for loading and saving "\*.nc" files.           | `kedro_datasets_experimental.netcdf`    |

- Added the following new core datasets:

| Type              | Description                                    | Location              |
| ----------------- | ---------------------------------------------- | --------------------- |
| `dask.CSVDataset` | A dataset for loading a CSV files using `dask` | `kedro_datasets.dask` |

- Extended preview feature to `yaml.YAMLDataset`.

## Bug fixes and other changes

- Added `metadata` parameter for a few datasets

## Breaking changes

- `netcdf.NetCDFDataset` moved from `kedro_datasets` to `kedro_datasets_experimental`.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Ian Whalen](https://github.com/ianwhale)
- [Charles Guan](https://github.com/charlesbmi)
- [Thomas Gölles](https://github.com/tgoelles)
- [Lukas Innig](https://github.com/derluke)
- [Michael Sexton](https://github.com/michaelsexton)
- [michal-mmm](https://github.com/michal-mmm)

# Release 3.0.1

## Bug fixes and other changes

- Removed arbitrary upper bound for `s3fs`.
- Added support for NetCDF4 via `engine="netcdf4"` and `engine="h5netcdf"` to `netcdf.NetCDFDataset`.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Charles Guan](https://github.com/charlesbmi)

# Release 3.0.0

## Major features and improvements

- Added the following new datasets:

| Type                   | Description                                             | Location                |
| ---------------------- | ------------------------------------------------------- | ----------------------- |
| `netcdf.NetCDFDataset` | A dataset for loading and saving `*.nc` files.          | `kedro_datasets.netcdf` |
| `ibis.TableDataset`    | A dataset for loading and saving using Ibis's backends. | `kedro_datasets.ibis`   |

- Added support for Python 3.12.
- Normalised optional dependencies names for datasets to follow [PEP 685](https://peps.python.org/pep-0685/). The `.` characters have been replaced with `-` in the optional dependencies names. Note that this might be breaking for some users. For example, users should now install optional dependencies for `pandas.ParquetDataset` from `kedro-datasets` like this:

```bash
pip install kedro-datasets[pandas-parquetdataset]
```

- Removed `setup.py` and move to `pyproject.toml` completely for `kedro-datasets`.

## Bug fixes and other changes

- If using MSSQL, `load_args:params` will be typecasted as tuple.
- Fixed bug with loading datasets from Hugging Face. Now allows passing parameters to the load_dataset function.
- Made `connection_args` argument optional when calling `create_connection()` in `sql_dataset.py`.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Riley Brady](https://github.com/riley-brady)
- [Andrew Cao](https://github.com/andrewcao1)
- [Eduardo Romero Lopez](https://github.com/eromerobilbomatica)
- [Jerome Asselin](https://github.com/jerome-asselin-buspatrol)

# Release 2.1.0

## Major features and improvements

- Added the following new datasets:

| Type                   | Description                                                 | Location                |
| ---------------------- | ----------------------------------------------------------- | ----------------------- |
| `matlab.MatlabDataset` | A dataset which uses `scipy` to save and load `.mat` files. | `kedro_datasets.matlab` |

- Extended preview feature for matplotlib, plotly and tracking datasets.
- Allowed additional parameters for sqlalchemy engine when using sql datasets.

## Bug fixes and other changes

- Removed Windows specific conditions in `pandas.HDFDataset` extra dependencies

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Samuel Lee SJ](https://github.com/samuel-lee-sj)
- [Felipe Monroy](https://github.com/felipemonroy)
- [Manuel Spierenburg](https://github.com/mjspier)

# Release 2.0.0

## Major features and improvements

- Added the following new datasets:

| Type                                       | Description                                                                                                                     | Location                     |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------- | ---------------------------- |
| `huggingface.HFDataset`                    | A dataset to load Hugging Face datasets using the [datasets](https://pypi.org/project/datasets) library.                        | `kedro_datasets.huggingface` |
| `huggingface.HFTransformerPipelineDataset` | A dataset to load pretrained Hugging Face transformers using the [transformers](https://pypi.org/project/transformers) library. | `kedro_datasets.huggingface` |

- Removed Dataset classes ending with "DataSet", use the "Dataset" spelling instead.
- Removed support for Python 3.7 and 3.8.
- Added [databricks-connect>=13.0](https://docs.databricks.com/aws/en/dev-tools/databricks-connect) support for Spark- and Databricks-based datasets.
- Bumped `s3fs` to latest calendar-versioned release.
- `PartitionedDataset` and `IncrementalDataset` now both support versioning of the underlying dataset.

## Bug fixes and other changes

- Fixed bug with loading models saved with `TensorFlowModelDataset`.
- Made dataset parameters keyword-only.
- Corrected pandas-gbq as py311 dependency.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Edouard59](https://github.com/Edouard59)
- [Miguel Rodriguez Gutierrez](https://github.com/MigQ2)
- [felixscherz](https://github.com/felixscherz)
- [Onur Kuru](https://github.com/kuruonur1)

# Release 1.8.0

## Major features and improvements

- Added the following new datasets:

| Type                       | Description                                                        | Location                |
| -------------------------- | ------------------------------------------------------------------ | ----------------------- |
| `polars.LazyPolarsDataset` | A `LazyPolarsDataset` using [polars](https://pola.rs/)'s Lazy API. | `kedro_datasets.polars` |

- Moved `PartitionedDataSet` and `IncrementalDataSet` from the core Kedro repo to `kedro-datasets` and renamed to `PartitionedDataset` and `IncrementalDataset`.
- Renamed `polars.GenericDataSet` to `polars.EagerPolarsDataset` to better reflect the difference between the two dataset classes.
- Added a deprecation warning when using `polars.GenericDataSet` or `polars.GenericDataset` that these have been renamed to `polars.EagerPolarsDataset`
- Delayed backend connection for `pandas.SQLTableDataset`, `pandas.SQLQueryDataset`, and `snowflake.SnowparkTableDataset`. In practice, this means that a dataset's connection details aren't used (or validated) until the dataset is accessed. On the plus side, the cost of connection isn't incurred regardless of when or whether the dataset is used.

## Bug fixes and other changes

- Fixed erroneous warning when using an cloud protocol file path with SparkDataSet on Databricks.
- Updated `PickleDataset` to explicitly mention `cloudpickle` support.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [PtrBld](https://github.com/PtrBld)
- [Alistair McKelvie](https://github.com/alamastor)
- [Felix Wittmann](https://github.com/hfwittmann)
- [Matthias Roels](https://github.com/MatthiasRoels)

# Release 1.7.1

## Bug fixes and other changes

- Pinned `tables` version on `kedro-datasets` for Python < 3.8.

## Upcoming deprecations for Kedro-Datasets 2.0.0

- Renamed dataset and error classes, in accordance with the [Kedro lexicon](https://github.com/kedro-org/kedro/wiki/Kedro-documentation-style-guide#kedro-lexicon). Dataset classes ending with "DataSet" are deprecated and will be removed in 2.0.0.

# Release 1.7.0

## Major features and improvements

- Added the following new datasets:

| Type                    | Description                                                                                                            | Location                |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------- | ----------------------- |
| `polars.GenericDataSet` | A `GenericDataSet` backed by [polars](https://pola.rs/), a lightning fast dataframe package built entirely using Rust. | `kedro_datasets.polars` |

## Bug fixes and other changes

- Fixed broken links in docstrings.
- Reverted PySpark pin to <4.0.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Walber Moreira](https://github.com/wmoreiraa)

# Release 1.6.0

## Major features and improvements

- Added support for Python 3.11.

# Release 1.5.3

## Bug fixes and other changes

- Made `databricks.ManagedTableDataSet` read-only by default.
  - The user needs to specify `write_mode` to allow `save` on the data set.
- Fixed an issue on `api.APIDataSet` where the sent data was doubly converted to json
  string (once by us and once by the `requests` library).
- Fixed problematic `kedro-datasets` optional dependencies, revert to `setup.py`

## Community contributions

# Release 1.5.2

## Bug fixes and other changes

- Fixed problematic `kedro-datasets` optional dependencies.

# Release 1.5.1

## Bug fixes and other changes

- Fixed problematic docstrings in `pandas.DeltaTableDataSet` causing Read the Docs builds on Kedro to fail.

# Release 1.5.0

## Major features and improvements

- Added the following new datasets:

| Type                       | Description                          | Location                |
| -------------------------- | ------------------------------------ | ----------------------- |
| `pandas.DeltaTableDataSet` | A dataset to work with delta tables. | `kedro_datasets.pandas` |

- Implemented lazy loading of dataset subpackages and classes.
  - Suppose that SQLAlchemy, a Python SQL toolkit, is installed in your Python environment. With this change, the SQLAlchemy library will not be loaded (for `pandas.SQLQueryDataSet` or `pandas.SQLTableDataSet`) if you load a different pandas dataset (e.g. `pandas.CSVDataSet`).
- Added automatic inference of file format for `pillow.ImageDataSet` to be passed to `save()`.

## Bug fixes and other changes

- Improved error messages for missing dataset dependencies.
  - Suppose that SQLAlchemy, a Python SQL toolkit, is not installed in your Python environment. Previously, `from kedro_datasets.pandas import SQLQueryDataSet` or `from kedro_datasets.pandas import SQLTableDataSet` would result in `ImportError: cannot import name 'SQLTableDataSet' from 'kedro_datasets.pandas'`. Now, the same imports raise the more helpful and intuitive `ModuleNotFoundError: No module named 'sqlalchemy'`.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [Daniel-Falk](https://github.com/daniel-falk)
- [afaqueahmad7117](https://github.com/afaqueahmad7117)
- [everdark](https://github.com/everdark)

# Release 1.4.2

## Bug fixes and other changes

- Fixed documentations of `GeoJSONDataSet` and `SparkStreamingDataSet`.
- Fixed problematic docstrings causing Read the Docs builds on Kedro to fail.

# Release 1.4.1

## Bug fixes and other changes

- Fixed missing `pickle.PickleDataSet` extras in `setup.py`.

# Release 1.4.0

## Major features and improvements

- Added the following new datasets:

| Type                          | Description                                         | Location               |
| ----------------------------- | --------------------------------------------------- | ---------------------- |
| `spark.SparkStreamingDataSet` | A dataset to work with PySpark Streaming DataFrame. | `kedro_datasets.spark` |

## Bug fixes and other changes

- Fixed problematic docstrings of `APIDataSet`.

# Release 1.3.0

## Major features and improvements

- Added the following new datasets:

| Type                             | Description                                             | Location                    |
| -------------------------------- | ------------------------------------------------------- | --------------------------- |
| `databricks.ManagedTableDataSet` | A dataset to access managed delta tables in Databricks. | `kedro_datasets.databricks` |

- Added pandas 2.0 support.
- Added SQLAlchemy 2.0 support (and dropped support for versions below 1.4).
- Added a save method to `APIDataSet`.
- Reduced constructor arguments for `APIDataSet` by replacing most arguments with a single constructor argument `load_args`. This makes it more consistent with other Kedro DataSets and the underlying `requests` API, and automatically enables the full configuration domain: stream, certificates, proxies, and more.
- Relaxed Kedro version pin to `>=0.16`.
- Added `metadata` attribute to all existing datasets. This is ignored by Kedro, but may be consumed by users or external plugins.

## Bug fixes and other changes

- Relaxed `delta-spark` upper bound to allow compatibility with Spark 3.1.x and 3.2.x.
- Upgraded required `polars` version to 0.17.
- Renamed `TensorFlowModelDataset` to `TensorFlowModelDataSet` to be consistent with all other plugins in Kedro-Datasets.

## Community contributions

Many thanks to the following Kedroids for contributing PRs to this release:

- [BrianCechmanek](https://github.com/BrianCechmanek)
- [McDonnellJoseph](https://github.com/McDonnellJoseph)
- [Danny Farah](https://github.com/dannyrfar)

# Release 1.2.0

## Major features and improvements

- Added `fsspec` resolution in `SparkDataSet` to support more filesystems.
- Added the `_preview` method to the Pandas `ExcelDataSet` and `CSVDataSet` classes.

## Bug fixes and other changes

- Fixed a docstring in the Pandas `SQLQueryDataSet` as part of the Sphinx revamp on Kedro.

# Release 1.1.1

## Bug fixes and other changes

- Fixed problematic docstrings causing Read the Docs builds on Kedro to fail.

# Release 1.1.0

## Major features and improvements

- Added the following new datasets:

| Type                             | Description                                                                                                        | Location                   |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------ | -------------------------- |
| `polars.CSVDataSet`              | A `CSVDataSet` backed by [polars](https://pola.rs/), a lighting fast dataframe package built entirely using Rust.  | `kedro_datasets.polars`    |
| `snowflake.SnowparkTableDataSet` | Work with [Snowpark](https://www.snowflake.com/en/product/features/snowpark/) DataFrames from tables in Snowflake. | `kedro_datasets.snowflake` |

## Bug fixes and other changes

- Add `mssql` backend to the `SQLQueryDataSet` DataSet using `pyodbc` library.
- Added a warning when the user tries to use `SparkDataSet` on Databricks without specifying a file path with the `/dbfs/` prefix.

# Release 1.0.2

## Bug fixes and other changes

- Change reference to `kedro.pipeline.Pipeline` object throughout test suite with `kedro.modular_pipeline.pipeline` factory.
- Relaxed PyArrow range in line with pandas.
- Fixed outdated links to the dill package documentation.

# Release 1.0.1

## Bug fixes and other changes

- Fixed docstring formatting in `VideoDataSet` that was causing the documentation builds to fail.

# Release 1.0.0

First official release of Kedro-Datasets.

Datasets are Kedro’s way of dealing with input and output in a data and machine-learning pipeline. [Kedro supports numerous datasets](https://docs.kedro.org/projects/kedro-datasets/) out of the box to allow you to process different data formats including Pandas, Plotly, Spark and more.

The datasets have always been part of the core Kedro Framework project inside `kedro.extras`. In Kedro `0.19.0`, we will remove datasets from Kedro to reduce breaking changes associated with dataset dependencies. Instead, users will need to use the datasets from the `kedro-datasets` repository instead.

## Major features and improvements

- Changed `pandas.ParquetDataSet` to load data using pandas instead of parquet.

# Release 0.1.0

The initial release of Kedro-Datasets.

## Thanks to our main contributors

We are also grateful to everyone who advised and supported us, filed issues or helped resolve them, asked and answered questions and were part of inspiring discussions.
