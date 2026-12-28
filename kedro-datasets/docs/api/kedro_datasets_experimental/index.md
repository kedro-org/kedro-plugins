---
description: "Overview of the `kedro_datasets_experimental` package, with every community-contributed dataset that can change or be removed in any release."
---

# kedro_datasets_experimental

::: kedro_datasets_experimental

## Dataset Classes

Name | Description
-----|------------
[chromadb.ChromaDBDataset](chromadb.ChromaDBDataset.md) | ``ChromaDBDataset`` loads a handle for adding, searching, and deleting entries in ChromaDB vector database collections.
[databricks.ExternalTableDataset](databricks.ExternalTableDataset.md) | ``ExternalTableDataset`` implementation to access external tables in Databricks.
[faiss.FAISSVectorStoreDataset](faiss.FAISSVectorStoreDataset.md) | ``FAISSVectorStoreDataset`` loads a handle for adding, searching, and deleting entries in a FAISS vector store.
[feast.FeastDataset](feast.FeastDataset.md) | ``FeastDataset`` loads and saves features to Feast.
[langchain.PromptDataset](langchain.PromptDataset.md) | ``PromptDataset`` loads a `langchain` prompt template.
[langfuse.EvaluationDataset](langfuse.EvaluationDataset.md) | ``EvaluationDataset`` manages Langfuse evaluation datasets for LLM experiment workflows, supporting local file syncing and remote dataset versioning.
[langfuse.PromptDataset](langfuse.PromptDataset.md) | ``PromptDataset`` provides a seamless integration between local prompt files (JSON/YAML) and Langfuse prompt management, supporting version control, labeling, and different synchronization policies.
[langfuse.TraceDataset](langfuse.TraceDataset.md) | ``TraceDataset`` provides Langfuse tracing clients for LLM observability and monitoring.
[mlrun.MLRunAbstractDataset](mlrun.MLRunAbstractDataset.md) | ``MLRunAbstractDataset`` base class for MLRun datasets, can be used directly for generic artifacts.
[mlrun.MLRunModel](mlrun.MLRunModel.md) | ``MLRunModel`` saves and loads ML models via MLRun with framework metadata and configurable file format.
[mlrun.MLRunDataframeDataset](mlrun.MLRunDataframeDataset.md) | ``MLRunDataframeDataset`` saves and loads pandas DataFrames as MLRun artifacts.
[mlrun.MLRunResult](mlrun.MLRunResult.md) | ``MLRunResult`` logs scalar results and metrics to MLRun with optional nested dict flattening.
[netcdf.NetCDFDataset](netcdf.NetCDFDataset.md) | ``NetCDFDataset`` loads/saves data from/to a NetCDF file using an underlying filesystem (e.g.: local, S3, GCS). It uses xarray to handle the NetCDF file.
[opik.EvaluationDataset](opik.EvaluationDataset.md) | ``EvaluationDataset`` manages Opik evaluation datasets for LLM experiment workflows.
[opik.PromptDataset](opik.PromptDataset.md) | ``PromptDataset`` manages prompts with Opik versioning support, returning either raw SDK objects or LangChain templates.
[opik.TraceDataset](opik.TraceDataset.md) | ``TraceDataset`` provides Opik tracing clients for observability and monitoring.
[optuna.StudyDataset](optuna.StudyDataset.md) | ``StudyDataset`` loads/saves an Optuna study, enabling distributed hyperparameter tuning.
[partitions.ParallelPartitionedDataset](partitions.ParallelPartitionedDataset.md) | ``ParallelPartitionedDataset`` extends ``PartitionedDataset`` to save partitions concurrently using a thread pool, with optional per-partition error logging.
[pypdf.PDFDataset](pypdf.PDFDataset.md) | ``PDFDataset`` loads data from PDF files using pypdf to extract text from pages. Read-only dataset.
[polars.PolarsDatabaseDataset](polars.PolarsDatabaseDataset.md) | ``PolarsDatabaseDataset`` implementation to access databases as Polars DataFrames. Loads from a SQL query, a `.sql` file (local or fsspec-backed), or a plain `table_name`; saves to a database table.
[prophet.ProphetModelDataset](prophet.ProphetModelDataset.md) | ``ProphetModelDataset`` loads/saves Facebook Prophet models to a JSON file using an underlying filesystem (e.g., local, S3, GCS). It uses Prophet's built-in serialisation to handle the JSON file.
[pytorch.PyTorchDataset](pytorch.PyTorchDataset.md) | ``PyTorchDataset`` loads and saves PyTorch models' `state_dict` using PyTorch's recommended zipfile serialization protocol. To avoid security issues with Pickle.
[rioxarray.GeoTIFFDataset](rioxarray.GeoTIFFDataset.md) | Loads and saves raster data files as xarray DataArrays. Supports single and multiband GeoTIFFs with CRS validation.
[safetensors.SafetensorsDataset](safetensors.SafetensorsDataset.md) | Loads and saves data using the SafeTensors library with support for multiple backends like numpy and torch.
[video.VideoDataset](video.VideoDataset.md) | Loads and saves video data as a sequence of images using OpenCV, supporting various codecs and formats.
[weaviate.WeaviateVectorStoreDataset](weaviate.WeaviateVectorStoreDataset.md) | ``WeaviateVectorStoreDataset`` loads a handle for adding, searching, and deleting entries in Weaviate vector database collections.
