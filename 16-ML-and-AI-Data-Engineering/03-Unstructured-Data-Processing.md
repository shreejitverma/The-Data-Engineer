---
type: concept
track: [ml]
tier: advanced
status: solid
prereqs: [data-engineering-for-machine-learning]
est_hours: 2
aliases: [Document processing, Document AI pipeline, Multimodal data processing, OCR pipeline]
sources: [Ray documentation - Ray Data https://docs.ray.io/en/latest/data/data.html, Apache Spark documentation - Binary File Data Source https://spark.apache.org/docs/latest/sql-data-sources-binaryFile.html, DuckDB documentation - read_blob https://duckdb.org/docs/stable/guides/file_formats/read_file, pypdf documentation https://pypdf.readthedocs.io, FFmpeg documentation - ffprobe https://ffmpeg.org/ffprobe.html, Smith - An Overview of the Tesseract OCR Engine ICDAR 2007, Examples executed with Ray 2.61.0 and DuckDB v2.0.1 and ffprobe 9.1]
---

# Unstructured Data Processing

## TL;DR

- Unstructured data (PDFs, scans, images, audio, video) is processed by turning each file into structured records: metadata, extracted text or features, and a pointer back to the immutable original.
- The original bytes stay in object storage; a catalog table holds one row per file (and often one per page or segment) with a content hash, extractor versions and extracted fields.
- Route work by content: born-digital PDFs have a text layer and need only parsing, while scanned pages need OCR, which costs orders of magnitude more per page.
- Ray Data suits heterogeneous CPU and GPU stages with model loading per worker; Spark suits metadata-heavy, SQL-shaped work over many files; both read binary files directly.
- Declare output schemas explicitly; per-file extraction returns sparse, type-varying fields, and inferred schemas break downstream readers, as Example 2 shows.

## Learning objectives

- Process documents, images, audio and video at scale as a pipeline of content-routed stages.
- Use OCR and layout parsing, and decide per page whether OCR is needed.
- Distribute processing with Ray Data and Spark, and choose between them.
- Store and catalog unstructured data with metadata, content hashes and lineage to the source bytes.

## Core concepts

### What makes unstructured data different

Structured pipelines move rows whose schema is known up front.
Unstructured pipelines move files whose useful content must first be extracted, and extraction is expensive, error-prone and versioned: a better OCR model next year changes the output for the same input.
Three consequences follow:

- **Keep the original bytes forever, and treat extracted data as a derived, re-computable view.**
  The source of truth is the file; text, captions, embeddings and metadata are cache entries keyed by (content hash, extractor version).
- **Cost is dominated by per-file compute, not by I/O.**
  Parsing a PDF, running OCR or transcribing an hour of audio costs far more CPU or GPU time than reading the bytes, so the scheduler must balance heterogeneous stages rather than only scan throughput.
- **Failures are per file and normal.**
  Corrupt PDFs, password-protected files, truncated videos and decompression bombs are expected at scale; the pipeline must isolate them, record why, and continue.

### Reference architecture

```mermaid
flowchart LR
    SRC[Uploads crawls and exports] --> RAW[Object storage raw zone immutable]
    RAW --> INV[Inventory and hashing]
    INV --> CAT[(File catalog table)]
    INV --> RT{Route by type and content}
    RT -->|PDF with text layer| PARSE[Text and layout parsing CPU]
    RT -->|Scanned page or image| OCR[OCR and layout models GPU]
    RT -->|Audio and video| ASR[Probe transcode transcribe GPU]
    PARSE --> EXT[(Extracted elements table)]
    OCR --> EXT
    ASR --> EXT
    EXT --> DOWN[Search indexes RAG training sets analytics]
    RT -->|Failure| DLQ[(Quarantine with reason)]
```

- **Inventory** lists files, computes a content hash and cheap metadata (size, MIME type from magic bytes, page count, dimensions, duration) and writes one catalog row per file.
- **Routing** reads the catalog, not the files, to decide which extractor each file or page needs.
- **Extraction** produces elements: text blocks, tables, figures, transcripts, frames, each with its page or timestamp, bounding box, confidence and extractor version.
- **Downstream** consumers read elements, never the raw files, so a re-extraction is a new version of a table, not a change to every consumer.

### Documents: parsing, OCR and layout

A PDF is a page-description format, not a text format.
A born-digital PDF stores glyphs with positions, so a parser such as pypdf or pdfminer can extract text, but reading order, columns, headers and tables must be reconstructed from coordinates.
A scanned PDF stores page images, so there is no text to extract until OCR recognizes it.
Many real files mix both: a typed cover letter followed by a scanned invoice.

Processing therefore runs per page, in three tiers of rising cost:

| Tier | Tooling examples | What it produces | Cost profile |
| :--- | :--- | :--- | :--- |
| Text-layer parsing | pypdf, pdfminer.six, PyMuPDF | Raw text and glyph positions | Milliseconds per page on CPU |
| OCR | Tesseract (LSTM engine), PaddleOCR, cloud OCR APIs | Text lines with boxes and confidences from pixels | Much higher per page; CPU or GPU |
| Layout and structure | Docling, Unstructured, vision-language models, cloud document AI services | Reading order, titles, tables as cells, figures, key-value pairs | Highest; usually GPU or a paid API |

The routing rule is simple and saves most of the cost: extract the text layer first and send only pages with too little text (or text that fails a quality check, such as mostly non-printable characters) to OCR.
Layout parsing is applied where structure matters, such as tables in financial filings, and skipped where plain text suffices.

OCR quality is a data quality problem.
Record per-page confidence, keep the page image reference, and sample low-confidence pages for human review; downstream RAG and training pipelines should be able to filter on confidence.
The document-parsing quality issues specific to retrieval are covered in The Distinguished Engineer's [Enterprise Retrieval Augmented Generation Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_02_Enterprise_Retrieval_Augmented_Generation_Architecture.md).

### Images, audio and video

- **Images** need decoding, validation (dimensions, color mode, corrupt files), perceptual hashing for near-duplicates, and model inference for captions, labels or embeddings.
  Store thumbnails and model outputs; never re-decode the originals for every query.
- **Audio** is probed for codec, sample rate, channels and duration, normalized (for example to 16 kHz mono for speech models), segmented, and transcribed; the transcript rows carry start and end offsets so they can be aligned back to the audio.
- **Video** is the most expensive: probe, sample frames or detect scene changes, extract the audio track, and run vision and speech models per segment.
  Process by time segment rather than by file, so one two-hour video does not become one straggler task.

How models consume images, audio and video is covered in [Multimodality](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/13-Agentic-AI/Agentic_AI_Zero_to_Godhood/Volume_02_Working_With_LLMs/Chapter_07_Multimodality.md); this note covers the data plumbing around them.

### Distributing the work: Ray Data and Spark

Both engines can read raw files and map functions over them, but they are optimized for different shapes of work.

**Ray Data** is a streaming execution engine for Python functions over blocks of Arrow data.
Its readers include `read_binary_files`, `read_images`, `read_audio`, `read_videos` and `read_webdataset` (all present in Ray 2.61).
`map_batches` accepts a callable class whose constructor loads a model once per worker, and per-stage resource requests (`num_cpus`, `num_gpus`, `concurrency`), so a CPU decoding stage and a GPU inference stage run concurrently in one pipeline with backpressure between them.
That is the natural fit for "decode on CPU, infer on GPU, write results", where keeping the GPUs fed is the cost lever.

**Spark** reads raw files with the `binaryFile` data source, which yields `path`, `modificationTime`, `length` and `content` columns, and runs per-file logic in Python UDFs or `mapInPandas`.
It is the better fit when the work is metadata-heavy and SQL-shaped: joining file inventories to business tables, deduplicating by hash, aggregating extraction results, or writing to an existing lakehouse.
GPU inference inside Spark is possible with stage-level scheduling, but loading a model per task and the JVM-to-Python boundary make it less natural than Ray for model-heavy stages.

| Concern | Ray Data | Spark |
| :--- | :--- | :--- |
| Execution model | Streaming operators with backpressure | Stages separated by shuffles |
| Heterogeneous CPU and GPU stages | First-class per operator | Possible with stage-level scheduling |
| Model loaded once per worker | Callable class in `map_batches` | Per-partition setup in `mapInPandas` |
| SQL, joins, large shuffles | Limited | Core strength |
| Lakehouse table writes | Parquet, Iceberg and Delta writers exist | Mature and transactional |

A common design uses both: Spark for inventory, joins and catalog maintenance; Ray for the inference-heavy extraction stage; open tables as the hand-off.
See [Spark Deployment and Operations](../08-Batch-Processing/08-Spark-Deployment-and-Operations.md) and [DataFrame Libraries and Python Parallelism](../08-Batch-Processing/11-DataFrame-Libraries-and-Python-Parallelism.md) for the engines themselves.

### Storing and cataloging

Large binaries do not belong in table rows.
Keep files in object storage under content-addressed or immutable paths, and keep a catalog table with one row per file:

| Column | Why |
| :--- | :--- |
| `uri` | Pointer to the immutable original |
| `sha256` | Identity, exact dedup, cache key for extraction, tamper evidence |
| `mime_type`, `size_bytes` | Routing and cost estimation; detect type from magic bytes, not extensions |
| `pages`, `width`, `height`, `duration_s` | Cheap structural metadata for routing and sizing |
| `source`, `ingested_at`, `license` | Provenance and retention |
| `pii_class`, `access_policy` | Governance; unstructured files often carry the most sensitive data |
| `extractor`, `extractor_version`, `status`, `error` | Which stages ran, which failed, and why |

Extracted elements go in a second table keyed by (`sha256`, page or segment, element index, extractor version), which makes re-extraction with a new model an append of a new version rather than an overwrite.
Both tables belong in an open table format and in the data catalog, so lineage and access control apply to unstructured data like everything else; see [Metadata Management and Data Catalogs](../14-Governance-and-Security/02-Metadata-Management-and-Data-Catalogs.md) and [Object Storage for Data Lakes](../05-Storage-and-File-Formats/01-Object-Storage-for-Data-Lakes.md).
For training, files are often repacked into large sequential shards (WebDataset tar files or similar) because millions of small object-store reads are slow and expensive; that is the [small files problem](../05-Storage-and-File-Formats/08-Small-Files-and-Compaction.md) in another guise.

### Sizing the work

The cost of a document pipeline is pages times cost per page for each tier.
For an assumed 10 million PDFs averaging 12 pages, 30% of pages scanned, and an assumed OCR throughput of 2 pages per second per CPU core (measure your own; it varies by an order of magnitude with resolution, language and engine):

$$
10^7 \times 12 \times 0.3 = 3.6 \times 10^7 \ \text{OCR pages}, \qquad \frac{3.6 \times 10^7}{2} = 1.8 \times 10^7 \ \text{core-seconds} = 5000 \ \text{core-hours}
$$

Running OCR on all 120 million pages instead would cost $1.2 \times 10^8 / 2 = 6 \times 10^7$ core-seconds, about 16,700 core-hours at the same rate, which is why text-layer routing comes first.

## Worked examples

The corpus is five generated files: a two-page born-digital PDF, a byte-identical copy of it, a two-page PDF whose second page is only an image of an invoice, the PNG of that invoice, and a two-second 16 kHz WAV file.
The generator pins the PDF creation date so the bytes and hashes are identical on every run.

### Example 1: inventory with DuckDB

DuckDB's `read_blob` reads whole files as `BLOB` values with their names and sizes, which is enough for a first inventory and exact-duplicate check without writing any Python.

```sql
SELECT filename, size, sha256(content)[1:12] AS sha256
FROM read_blob('corpus/*')
ORDER BY filename;
```

| filename | size | sha256 |
| :--- | ---: | :--- |
| corpus/call.wav | 64044 | 3f806962fcdc |
| corpus/invoice_scanned.pdf | 3486 | fbe3c28b68ba |
| corpus/report.pdf | 1570 | ef20ef5712c6 |
| corpus/report_copy.pdf | 1570 | ef20ef5712c6 |
| corpus/scan_page.png | 1891 | 871015903031 |

The two report files share a hash, so extraction should run once and both catalog rows should point at the same extracted elements.
Reading whole files into memory is fine for an inventory of small files on one node; at scale, the same hashing runs inside a distributed map.

### Example 2: a Ray Data extraction and routing stage

The script reads every file as bytes with its path, derives type-specific metadata, counts PDF pages whose text layer has fewer than 20 characters (the OCR queue), and writes a Parquet manifest.

```python
import hashlib, io, os, wave
import pyarrow as pa
import ray
from PIL import Image
from pypdf import PdfReader

MIN_TEXT_CHARS = 20  # a page with fewer extracted characters is treated as scanned
SCHEMA = pa.schema([
    ("file", pa.string()), ("kind", pa.string()), ("size_bytes", pa.int64()),
    ("sha256", pa.string()), ("pages", pa.int64()), ("pages_needing_ocr", pa.int64()),
    ("width", pa.int64()), ("height", pa.int64()), ("duration_s", pa.float64()),
    ("text_chars", pa.int64()),
])

def describe(row: dict) -> dict:
    data, path = row["bytes"], row["path"]
    ext = os.path.splitext(path)[1].lstrip(".").lower()
    meta = {"file": os.path.basename(path), "kind": ext, "size_bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest()[:12], "pages": None,
            "pages_needing_ocr": None, "width": None, "height": None,
            "duration_s": None, "text_chars": None}
    if ext == "pdf":
        lengths = [len((p.extract_text() or "").strip()) for p in PdfReader(io.BytesIO(data)).pages]
        meta.update(pages=len(lengths), text_chars=sum(lengths),
                    pages_needing_ocr=sum(n < MIN_TEXT_CHARS for n in lengths))
    elif ext == "png":
        w, h = Image.open(io.BytesIO(data)).size
        meta.update(width=w, height=h, pages=1, pages_needing_ocr=1, text_chars=0)
    elif ext == "wav":
        with wave.open(io.BytesIO(data)) as wf:
            meta.update(duration_s=round(wf.getnframes() / wf.getframerate(), 3))
    return meta

ray.init(num_cpus=2, include_dashboard=False, log_to_driver=False)
ds = ray.data.read_binary_files(os.path.abspath("corpus"), include_paths=True)
manifest = ds.map(describe).map_batches(
    lambda t: t.select(SCHEMA.names).cast(SCHEMA), batch_format="pyarrow")
manifest.write_parquet(os.path.abspath("manifest"))
```

Run with `uv run --no-project --python 3.12 --with "ray[data]" --with pypdf --with pillow python ray_manifest.py`, then query the manifest in DuckDB:

```sql
SELECT file, kind, size_bytes, sha256, pages, pages_needing_ocr, text_chars, width, height, duration_s
FROM read_parquet('manifest/*.parquet')
ORDER BY file;
```

| file | kind | size_bytes | sha256 | pages | pages_needing_ocr | text_chars | width | height | duration_s |
| :--- | :--- | ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| call.wav | wav | 64044 | 3f806962fcdc | NULL | NULL | NULL | NULL | NULL | 2.0 |
| invoice_scanned.pdf | pdf | 3486 | fbe3c28b68ba | 2 | 1 | 194 | NULL | NULL | NULL |
| report.pdf | pdf | 1570 | ef20ef5712c6 | 2 | 0 | 658 | NULL | NULL | NULL |
| report_copy.pdf | pdf | 1570 | ef20ef5712c6 | 2 | 0 | 658 | NULL | NULL | NULL |
| scan_page.png | png | 1891 | 871015903031 | 1 | 1 | 0 | 800 | 300 | NULL |

The mixed PDF is caught at page granularity: one page has a text layer, one needs OCR, so only that page goes to the expensive queue.
The Ray hashes match the DuckDB inventory, so both tools agree on file identity.

Two details came from real failures while building this example.
The first version wrote with relative paths and produced an empty `manifest` directory, because Ray workers do not share the driver's working directory; use absolute or object-store URIs.
The second version omitted the `cast(SCHEMA)` step, and DuckDB then refused the manifest:

```text
Conversion Error: ... failed to cast column "width" from type BIGINT to "NULL"
```

Ray inferred each output block's schema from its rows, so a block containing only PDFs typed `width` as Arrow `null` while the PNG's block typed it as `int64`, and the Parquet files disagreed.
Extraction functions naturally return sparse, type-varying fields, so declare the output schema and cast to it before writing; `union_by_name` on the reader only hides the problem from one consumer.

### Example 3: routing summary and duplicate check

```sql
SELECT sha256, count(*) AS copies, string_agg(file, ', ' ORDER BY file) AS files
FROM read_parquet('manifest/*.parquet')
GROUP BY sha256 HAVING count(*) > 1;
```

| sha256 | copies | files |
| :--- | ---: | :--- |
| ef20ef5712c6 | 2 | report.pdf, report_copy.pdf |

```sql
SELECT kind, count(*) AS files, sum(pages) AS pages, sum(pages_needing_ocr) AS ocr_pages,
       sum(size_bytes) AS bytes
FROM read_parquet('manifest/*.parquet')
GROUP BY kind ORDER BY kind;
```

| kind | files | pages | ocr_pages | bytes |
| :--- | ---: | ---: | ---: | ---: |
| pdf | 3 | 6 | 1 | 6626 |
| png | 1 | 1 | 1 | 1891 |
| wav | 1 | NULL | NULL | 64044 |

On a real corpus this summary is the cost forecast: OCR pages times OCR cost per page, audio seconds times transcription cost per second.
Computing it from the catalog before launching GPU stages is how you size a cluster or a cloud API budget instead of discovering the bill afterwards.
Deduplicating by hash before extraction would remove one of the three PDFs, a third of the PDF parsing work in this toy corpus.

### Example 4: probing media without decoding it

```sh
ffprobe -v error -show_entries format=format_name,duration,bit_rate:stream=codec_name,sample_rate,channels -of json corpus/call.wav
```

```json
{
    "streams": [
        {
            "codec_name": "pcm_s16le",
            "sample_rate": "16000",
            "channels": 1
        }
    ],
    "format": {
        "format_name": "wav",
        "duration": "2.000000",
        "bit_rate": "256176"
    }
}
```

`ffprobe` (FFmpeg 9.1 here) reads container headers rather than decoding the stream, so it fills catalog columns for audio and video cheaply.
Durations and codecs drive routing: files already at 16 kHz mono skip resampling, and total duration sizes the transcription stage.

### Example 5: a GPU OCR stage in Ray Data (illustrative)

This stage was not run here, because the machine has no GPU and no OCR engine installed; it shows the shape of a model-heavy stage with the `map_batches` parameters present in Ray 2.61.

```python
class OcrModel:
    def __init__(self, model_name: str):
        self.model = load_ocr_model(model_name)        # placeholder: your OCR or layout model, loaded once per actor

    def __call__(self, batch: dict) -> dict:
        batch["text"] = self.model.recognize(batch["page_png"])   # placeholder API
        return batch

pages_to_ocr = manifest_pages.filter(lambda r: r["text_chars"] < MIN_TEXT_CHARS)
ocr_results = pages_to_ocr.map_batches(
    OcrModel,
    fn_constructor_kwargs={"model_name": "my-ocr-model"},
    batch_size=32,
    num_gpus=1,
    concurrency=4,          # four actors, one GPU each
)
```

The callable class is the important part: the model loads once per actor rather than once per batch, and `concurrency` with `num_gpus` lets Ray schedule exactly as many model replicas as there are GPUs while CPU stages upstream keep them fed.

## Pitfalls

- Overwriting extracted text in place when the extractor improves, which loses the ability to reproduce what downstream models and indexes were built from.
- Running OCR on every page when most have a text layer, multiplying cost for no gain.
- Treating a file as a unit of work for long videos or huge PDFs, which creates stragglers; split by page or time segment.
- Detecting file type from the extension instead of magic bytes, so mislabelled files crash the wrong extractor.
- Letting one corrupt or malicious file (encrypted PDF, decompression bomb, truncated video) fail a whole batch instead of quarantining it with a reason.
- Inferring output schemas from sparse per-file dictionaries, which produces null-typed columns and incompatible Parquet files.
- Using relative paths in distributed workers, whose working directory is not the driver's.
- Storing binaries inside table rows, which bloats scans and breaks engines' row-size assumptions.
- Ignoring OCR confidence downstream, so garbled text silently enters search indexes and training sets.
- Forgetting governance: scanned forms, call recordings and photos often hold the most sensitive PII in the company.

## Interview questions

> [!question]- mlde-unstructured-source-of-truth | In an unstructured pipeline, what is the source of truth and what is derived?
> The original file bytes, stored immutably, are the source of truth.
> Text, metadata, transcripts and embeddings are derived views keyed by content hash and extractor version, so they can be recomputed.

> [!question]- mlde-unstructured-ocr-routing | How do you avoid paying for OCR on every PDF page?
> Extract the text layer first and route only pages with too little or garbled text to OCR.
> Born-digital pages parse in milliseconds, while OCR costs far more per page.

> [!question]- mlde-unstructured-ray-vs-spark | When would you choose Ray Data over Spark for unstructured processing?
> For model-heavy stages that mix CPU decoding and GPU inference, where Ray's streaming operators, per-stage GPU requests and once-per-actor model loading keep GPUs busy.
> Spark is the better fit for metadata-heavy, SQL-shaped work such as joins, dedup and catalog maintenance.

> [!question]- mlde-unstructured-catalog | What columns does a file catalog for unstructured data need?
> A URI to the immutable original, a content hash, MIME type and size, structural metadata such as pages or duration, provenance and license, governance tags, and extractor versions with status and error.
> Routing, dedup, cost forecasting and lineage all read the catalog instead of the files.

> [!question]- mlde-unstructured-hash | Why compute a content hash for every file?
> It gives identity independent of path, so duplicates are extracted once.
> It also serves as the cache key for extraction results and as tamper evidence.

> [!question]- mlde-unstructured-schema | A Ray job writes Parquet that a downstream reader rejects with a null-type cast error. What happened?
> Ray inferred each block's schema from its rows, and a block where an optional field was always None typed it as null.
> Declare an explicit Arrow schema and cast each batch to it before writing.

> [!question]- mlde-unstructured-stragglers | Why split long videos and large PDFs into segments before processing?
> A two-hour video as one task becomes a straggler that holds the whole job.
> Segments by page or time give even task sizes and finer-grained retry.

> [!question]- mlde-unstructured-failures | How should a pipeline handle a corrupt or encrypted file?
> Catch the failure per file, record it in the catalog with a reason, move it to quarantine and continue.
> At scale, bad files are normal input, not exceptional events.

## Further reading

- Ray documentation, [Ray Data](https://docs.ray.io/en/latest/data/data.html) - readers, `map_batches`, actors and GPU scheduling.
- Apache Spark documentation, [Binary File Data Source](https://spark.apache.org/docs/latest/sql-data-sources-binaryFile.html).
- DuckDB documentation, [read_blob and read_text](https://duckdb.org/docs/stable/guides/file_formats/read_file).
- Ray Smith, "An Overview of the Tesseract OCR Engine", ICDAR 2007 - how classic OCR segments and recognizes text.
- FFmpeg documentation, [ffprobe](https://ffmpeg.org/ffprobe.html).
- [LLM Training Data Pipelines](02-LLM-Training-Data-Pipelines.md) - quality filtering and dedup applied to extracted text.
- [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md) - protecting what extraction reveals.

## Related in the library

- [High Throughput Data Loaders and Storage IO](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_10_AI_Infrastructure_on_Cloud/Chapter_07_High_Throughput_Data_Loaders_and_Storage_IO.md) - object-store loading and WebDataset sharding for training.
- [Enterprise Retrieval Augmented Generation Architecture](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_12_AI_Applications_MLOps_and_Data_Platforms/Chapter_02_Enterprise_Retrieval_Augmented_Generation_Architecture.md) - document parsing quality, chunking and ingestion for retrieval.
- [Multimodality](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/13-Agentic-AI/Agentic_AI_Zero_to_Godhood/Volume_02_Working_With_LLMs/Chapter_07_Multimodality.md) - how models consume images, audio and video.
- [NLP and LLMs for Finance](https://github.com/shreejitverma/The-Quant-Prep/blob/main/10-Machine-Learning-for-Finance/09-NLP-and-LLMs-for-Finance.md) - text sources, novelty detection and timestamp leakage, applied in finance.
- [The-Data-Scientist: Text Preprocessing and Tokenization](https://github.com/shreejitverma/The-Data-Scientist/blob/main/12-Natural-Language-Processing/01-Text-Preprocessing-and-Tokenization.md) - cleaning and tokenizing text for models.
- [The-Data-Scientist: Digital Images and OpenCV Fundamentals](https://github.com/shreejitverma/The-Data-Scientist/blob/main/13-Computer-Vision/01-Digital-Images-and-OpenCV-Fundamentals.md) - image representation and processing basics.
- [The-Data-Scientist: Sentence Embeddings and Semantic Search](https://github.com/shreejitverma/The-Data-Scientist/blob/main/12-Natural-Language-Processing/07-Sentence-Embeddings-and-Semantic-Search.md) - embedding models and similarity search from the modeling side.
