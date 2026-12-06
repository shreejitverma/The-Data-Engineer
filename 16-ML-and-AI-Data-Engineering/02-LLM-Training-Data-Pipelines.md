---
type: concept
track: [ml]
tier: senior
status: solid
prereqs: [data-engineering-for-machine-learning]
est_hours: 2
aliases: [Pretraining data pipeline, Web-scale text curation, MinHash LSH, Near-duplicate detection]
sources: [Penedo et al. - The FineWeb Datasets NeurIPS 2024 Datasets and Benchmarks https://arxiv.org/abs/2406.17557, Rae et al. - Scaling Language Models Methods Analysis and Insights from Training Gopher 2021 appendix A https://arxiv.org/abs/2112.11446, Lee et al. - Deduplicating Training Data Makes Language Models Better ACL 2022 https://arxiv.org/abs/2107.06499, Broder - On the Resemblance and Containment of Documents 1997, Leskovec Rajaraman Ullman - Mining of Massive Datasets ch. 3, Wenzek et al. - CCNet Extracting High Quality Monolingual Datasets from Web Crawl Data LREC 2020, Brown et al. - Language Models are Few-Shot Learners 2020 appendix C, Xie et al. - DoReMi Optimizing Data Mixtures Speeds Up Language Model Pretraining NeurIPS 2023, Longpre et al. - The Data Provenance Initiative 2023, Examples executed with Python 3 standard library under uv]
---

# LLM Training Data Pipelines

## TL;DR

- A pretraining corpus is the output of a batch pipeline over petabytes of crawled pages: extract text, identify language, filter for quality, deduplicate, scrub PII and unsafe content, decontaminate against benchmarks, mix sources, tokenize and shard.
- Most of the raw web is removed: FineWeb reports about 36 trillion tokens after base filtering of 96 Common Crawl snapshots and 15 trillion in the released dataset after deduplication and further filters.
- Near-duplicate detection uses MinHash signatures to estimate Jaccard similarity and LSH banding to avoid comparing all pairs; the band and row counts set the similarity threshold.
- Heuristic quality rules (Gopher, C4) are cheap, auditable and remove obvious junk; model-based classifiers (FineWeb-Edu) select for a target quality at much higher compute cost.
- Every filter is a data-engineering decision with a measurable effect on the model, so each stage must be versioned, reversible and logged with per-document provenance.

## Learning objectives

- Build a pipeline for web-scale text covering extraction, language identification, quality filtering and deduplication, and size its stages.
- Apply near-duplicate detection with MinHash and LSH, and choose band and row parameters for a target similarity.
- Scrub PII and unsafe content, and explain the recall and bias trade-offs of regex rules and classifiers.
- Build data mixtures and track provenance from source document to training shard.

## Core concepts

### What makes this a data engineering problem

The model architecture of a frontier LLM is published and largely shared across labs; the training data is what differs.
The Distinguished Engineer's [Pretraining and Scaling Laws](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/13-Agentic-AI/Agentic_AI_Zero_to_Godhood/Volume_01_LLM_Foundations/Chapter_04_Pretraining_and_Scaling_Laws.md) covers why data quantity and quality matter for loss and gives a short tour of the stages.
This note covers how a data engineer builds those stages at scale: their order, their cost, their failure modes and how to make the output reproducible.

The workload has an unusual shape.
It is a pure batch job over a mostly append-only input (crawl snapshots), dominated by CPU-bound text processing and by two global operations, deduplication and mixing, that need a shuffle across the whole corpus.
Throughput matters more than latency, and each stage's output is an intermediate dataset that researchers will want to re-filter with different thresholds.

```mermaid
flowchart LR
    CC[Crawl snapshots WARC] --> EX[Text extraction]
    EX --> URL[URL and domain filters]
    URL --> LID[Language identification]
    LID --> Q[Quality filters heuristic and model]
    Q --> RP[Repetition removal]
    RP --> DD[Near-duplicate removal MinHash LSH]
    DD --> PII[PII and safety scrubbing]
    PII --> DC[Benchmark decontamination]
    DC --> MIX[Source mixing and sampling weights]
    MIX --> TOK[Tokenize pack and shard]
    TOK --> TR[Training data loader]
```

### Extraction

Common Crawl publishes each snapshot as WARC files (raw HTTP responses), WAT files (metadata) and WET files (its own plain-text extraction).
FineWeb found WET text kept too much boilerplate and menu text, and re-extracted from WARC with the trafilatura library; Gopher's MassiveWeb used its own tree-based extractor that preserved indentation and bullets.
Extraction is the most CPU-expensive stage because it parses every HTML page, so it is run once and its output stored, with the extractor version recorded on every document.
Changing the extractor later means re-running everything downstream, so it is the stage to get right first.

### Language identification and URL filtering

A fastText language classifier scores each document; FineWeb kept English documents scoring at least 0.65.
URL and domain blocklists remove adult and spam domains cheaply before any per-token work; FineWeb used the UT1 blocklists.
Both are high-throughput filters that should run early, because every document they drop is a document no later stage pays for.

### Quality filtering

Two families exist, and production pipelines use both.

- **Heuristic rules** compute document statistics and drop outliers.
  The Gopher rules (Rae et al., appendix A) drop documents outside 50 to 100,000 words, with mean word length outside 3 to 10 characters, with a symbol-to-word ratio above 0.1 for `#` or ellipsis, with more than 90% of lines starting with a bullet or more than 30% ending with an ellipsis, with fewer than 80% of words containing a letter, or containing fewer than two of the stop words "the, be, to, of, and, that, have, with".
  C4 adds rules such as dropping lines without terminal punctuation and pages mentioning lorem ipsum or containing curly brackets.
  FineWeb applied the Gopher rules, all C4 rules except terminal punctuation (which alone removed about 30% of tokens), and three custom rules it derived by comparing high- and low-quality snapshots.
- **Model-based filters** train a classifier or language model to score quality.
  CCNet keeps documents with low perplexity under a language model trained on Wikipedia.
  FineWeb-Edu had Llama-3-70B-Instruct rate 460,000 pages for educational value on a 0 to 5 scale, trained a small regression head on embeddings to imitate it, and kept pages scoring at least 3, leaving 1.3 trillion tokens; scoring 15 trillion tokens took about 6,000 H100 GPU hours.

Heuristics are cheap, explainable and stable, but blunt.
Classifiers are precise about what they target, but encode the biases of their reference set: a Wikipedia-perplexity filter removes dialects and informal registers along with spam.
Record every rule's decision per document, not just the survivors, so a researcher can ask "what did rule X remove" and re-run with a different threshold without re-extracting.

### Exact and near-duplicate removal

Duplicates waste compute and cause memorization.
Lee et al. found a single 61-word sentence repeated more than 60,000 times in C4, and that models trained on deduplicated data emitted memorized text about ten times less often while reaching the same or better accuracy.

- **Exact duplicates** are found by hashing normalized text (lower-cased, whitespace and punctuation collapsed) and grouping by hash.
  This is a single shuffle by hash key.
- **Near duplicates** share most content but differ in boilerplate, dates or small edits, so their hashes differ.
  Comparing every pair is impossible: $n = 2 \times 10^9$ documents would need $2 \times 10^{18}$ comparisons.
- **Substring duplicates** are long repeated spans inside otherwise distinct documents, such as license text; Lee et al. remove them with a suffix array over the corpus.

#### MinHash

Represent each document as a set of shingles, for example word $n$-grams, and measure similarity with Jaccard: $J(A, B) = |A \cap B| / |A \cup B|$.
Broder's observation is that for a random permutation $\pi$ of the shingle universe, the probability that the minimum element of $A$ and of $B$ under $\pi$ coincide equals their Jaccard similarity:

$$
\Pr[\min \pi(A) = \min \pi(B)] = J(A, B)
$$

Apply $k$ independent hash functions as stand-ins for permutations, keep the minimum hash of each, and the fraction of the $k$ positions where two signatures agree estimates $J$ with standard error $\sqrt{J(1-J)/k}$.
A document of any length becomes a fixed $k$-integer signature.

#### LSH banding

Split each signature into $b$ bands of $r$ rows ($k = br$) and hash each band.
Two documents become a candidate pair if any band matches exactly.
For a pair with similarity $s$, one band matches with probability $s^r$, so:

$$
P(\text{candidate}) = 1 - (1 - s^r)^b
$$

This is an S-curve with its steepest point near $s \approx (1/b)^{1/r}$.
More rows per band push the threshold up and sharpen it; more bands push it down and raise recall.
Candidates are then either accepted directly or verified with the signature estimate, and duplicate pairs are merged into clusters with connected components, keeping one document per cluster.
FineWeb used word 5-grams and 112 hash functions in 14 bands of 8, targeting documents at least 75% similar, with transitive clustering.

#### Dedup scope is a quality decision

FineWeb first deduplicated globally across all 96 snapshots, which removed up to 90% of older snapshots, and the result trained worse models than RefinedWeb.
The documents that survived in old snapshots were worse than the ones removed, because content that persists unchanged across crawls tends to be high quality and content unique to one crawl tends to be ads and keyword lists.
Deduplicating each snapshot independently gave about 20 trillion tokens and matched RefinedWeb.
The lesson for a data engineer: a dedup scope, like a filter threshold, is a hyperparameter to be measured with small training runs, not an obvious correctness fix.

### PII and unsafe content

PII scrubbing is a compliance obligation and a memorization risk, since models can regurgitate training text.

- **Regex rules** catch structured identifiers: emails, IP addresses, phone numbers, credit card numbers with a Luhn check.
  They are fast and auditable but have false positives (version strings that look like IPs) and miss unstructured PII such as names and addresses.
  FineWeb anonymized email addresses and public IP addresses with regex.
- **NER models** such as Microsoft Presidio's recognizers find names, locations and other free-text entities, at far higher cost and with their own error rates.
- **Replacement strategy** matters: replacing with a typed placeholder such as `<EMAIL>` keeps sentence structure, while deleting the document loses good text.

Unsafe content is handled with URL blocklists, classifiers for toxicity and adult content, and in some pipelines a search engine's safe-search signal (Gopher used Google SafeSearch rather than word lists, because word lists disproportionately remove inoffensive text associated with minority groups).
Every safety filter has a recall-versus-collateral trade-off; measure what it removes, not only what it keeps.
The governance side of PII handling is in [PII Masking and Anonymization](../14-Governance-and-Security/04-PII-Masking-and-Anonymization.md).

### Decontamination

If benchmark test items are in the training data, evaluation measures recall rather than capability.
The GPT-3 paper measured overlap with 13-gram matching between benchmark items and training documents.
Decontamination is an anti-join: build a set of $n$-grams from every evaluation set, stream the corpus, and drop or mask documents that share any.
It must re-run whenever a new benchmark is adopted, so keep the corpus addressable by document id rather than only as packed token shards.

### Mixing, tokenization and sharding

A training corpus is a weighted mixture of sources: filtered web, code, books, papers, encyclopedic text, math.
Weights are chosen with small proxy runs; DoReMi, for example, learns domain weights with a small proxy model and transfers them to a large one.
The data engineer's job is to make the mixture a declarative, versioned config (source, snapshot, filter version, weight, epochs) and to make sampling deterministic given a seed.

Tokenization converts text to integer ids with a fixed tokenizer version, then packs documents into fixed-length sequences separated by an end-of-text token, shuffles, and writes shards sized for the data loader, typically flat binary arrays or WebDataset tar shards.
Feeding those shards to accelerators is covered in [High Throughput Data Loaders and Storage IO](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_10_AI_Infrastructure_on_Cloud/Chapter_07_High_Throughput_Data_Loaders_and_Storage_IO.md).

### Provenance and reproducibility

The Data Provenance Initiative audited widely used fine-tuning datasets and found license information frequently missing or wrong, which is a legal risk that a pipeline must make answerable.
Carry, for every document through every stage:

- Source, snapshot id and original URL, plus the license or terms under which it was collected.
- The version of every stage that touched it (extractor, language model, filter config, dedup run).
- The decision each filter made, including drops, written to a side table rather than discarded.
- The shard and offset it ended up in, so a takedown request can be traced to every training artifact containing the document.

Store intermediates in an open table format partitioned by source and snapshot, with stage version as a column, so a re-run of one stage writes a new version rather than overwriting; [Data Lineage and OpenLineage](../13-Data-Quality-and-Observability/06-Data-Lineage-and-OpenLineage.md) covers the lineage model.

### Running it at scale

Most stages are embarrassingly parallel per document and run as map tasks over shards on Spark, Ray or purpose-built frameworks such as Hugging Face datatrove or NVIDIA NeMo Curator.
Deduplication is the exception: it needs every document's band keys grouped together, which is a full shuffle.
For an assumed $2 \times 10^9$ documents with FineWeb's 112 hashes and 14 bands, the computation in the examples below gives:

| Quantity | Size |
| :--- | ---: |
| MinHash signatures, 64-bit hashes | 1.79 TB |
| MinHash signatures, 32-bit hashes | 0.90 TB |
| Band records to shuffle (14 per document) | $2.8 \times 10^{10}$ |
| Shuffle volume at 16 bytes per record | about 448 GB |
| All-pairs comparisons avoided | $2.0 \times 10^{18}$ |

The shuffle is large but ordinary for Spark, while all-pairs comparison is impossible, which is the whole point of LSH.
The clustering step after it is a connected-components job over candidate edges, usually far smaller than the shuffle.
See [Spark Shuffles and Partitioning](../08-Batch-Processing/04-Spark-Shuffles-and-Partitioning.md) for sizing the shuffle.

## Worked examples

All scripts use only the Python standard library and run with `uv run --no-project python <script>.py`; outputs are pasted from real runs and are identical across reruns.

### Example 1: exact and near-duplicate detection with MinHash and LSH

The corpus has six short documents: `a` is a news sentence, `b` is `a` plus a newsletter footer, `c` is `a` with different case and spacing, `d` is a paraphrase of `a`, and `e` and `f` differ in one word ("three" versus "four").

```python
import hashlib, itertools, re
from collections import defaultdict

NUM_PERM, BANDS = 128, 32
ROWS = NUM_PERM // BANDS
PRIME = (1 << 61) - 1
DOCS = {...}  # the six documents described above, keyed a to f

def normalize(text):
    return " ".join(re.findall(r"[a-z0-9]+", text.lower()))

def shingles(text, n=3):
    words = normalize(text).split()
    return {" ".join(words[i:i + n]) for i in range(len(words) - n + 1)}

def h64(s):
    return int.from_bytes(hashlib.blake2b(s.encode(), digest_size=8).digest(), "big")

# fixed seeds: a*x + b mod p is a universal hash family standing in for random permutations
PARAMS = [(h64(f"a{i}") % (PRIME - 1) + 1, h64(f"b{i}") % PRIME) for i in range(NUM_PERM)]

def minhash(sh):
    xs = [h64(s) for s in sh]
    return [min((a * x + b) % PRIME for x in xs) for a, b in PARAMS]

# exact dedup: group by a hash of normalized text
exact = defaultdict(list)
for k, v in DOCS.items():
    exact[hashlib.sha256(normalize(v).encode()).hexdigest()[:12]].append(k)

# LSH: a pair is a candidate if any band of r rows matches exactly
sig = {k: minhash(shingles(v)) for k, v in DOCS.items()}
buckets = defaultdict(set)
for k, s in sig.items():
    for band in range(BANDS):
        buckets[(band, tuple(s[band * ROWS:(band + 1) * ROWS]))].add(k)
candidates = {tuple(sorted(p)) for ks in buckets.values() if len(ks) > 1
              for p in itertools.combinations(ks, 2)}
```

Output:

```text
exact duplicate groups: [['a', 'c']]

perms=128 bands=32 rows=4
pair  true_jaccard  minhash_estimate  lsh_candidate
a-b          0.852             0.836           True
a-c          1.000             1.000           True
a-d          0.146             0.133          False
b-c          0.852             0.836           True
b-d          0.133             0.109          False
c-d          0.146             0.133          False
e-f          0.739             0.695           True
pairs with nonzero Jaccard shown; all other pairs have Jaccard 0.000
```

Four lessons are in this output.
Normalization turns `c` into an exact duplicate of `a`, which a cheap hash join removes before MinHash runs.
The MinHash estimates track the true Jaccard values within about 0.04, consistent with a standard error of $\sqrt{0.85 \times 0.15 / 128} \approx 0.03$.
The paraphrase `d` shares only 15% of its 3-grams with `a` and is not a candidate: MinHash finds copies, not documents with the same meaning, which would need embeddings.
The pair `e` and `f` is flagged although the documents state different facts; at a 0.7 threshold, near-duplicate removal will delete some legitimately distinct pages, such as templated product or weather pages, and that is accepted as the price of removing boilerplate copies.

The fixed seeds are a reproducibility requirement, not a convenience: different hash parameters produce different clusters, so the dedup run must record them alongside its output.

### Example 2: choosing bands and rows

```python
configs = {"example b=32 r=4": (32, 4), "FineWeb b=14 r=8": (14, 8)}
for s in [0.3, 0.5, 0.6, 0.7, 0.75, 0.8, 0.9]:
    print(s, [round(1 - (1 - s**r)**b, 3) for b, r in configs.values()])
```

| Jaccard $s$ | $b=32, r=4$ | $b=14, r=8$ (FineWeb) |
| ---: | ---: | ---: |
| 0.3 | 0.229 | 0.001 |
| 0.5 | 0.873 | 0.053 |
| 0.6 | 0.988 | 0.211 |
| 0.7 | 1.000 | 0.565 |
| 0.75 | 1.000 | 0.772 |
| 0.8 | 1.000 | 0.924 |
| 0.9 | 1.000 | 1.000 |

The threshold approximation $(1/b)^{1/r}$ is 0.420 for $b=32, r=4$ and 0.719 for $b=14, r=8$.
The small-example configuration flags 23% of pairs that are only 30% similar, which would be far too aggressive on a real corpus without a verification step.
FineWeb's configuration is nearly silent below 0.5 and catches 92% of pairs at 0.8, matching its 75% target.
Choose $b$ and $r$ by plotting this curve for the similarity at which you consider two documents the same, then decide whether false positives near the threshold are verified with the full signature or accepted.

### Example 3: heuristic quality filtering and PII scrubbing

The script implements a subset of the Gopher rules quoted above and two regex PII scrubbers.

```python
STOP_WORDS = {"the", "be", "to", "of", "and", "that", "have", "with"}

def gopher_reasons(text):
    words = text.split()
    lines = [ln for ln in text.splitlines() if ln.strip()]
    reasons = []
    if not 50 <= len(words) <= 100_000:
        reasons.append(f"word_count={len(words)}")
    mean_len = sum(len(w) for w in words) / max(len(words), 1)
    if not 3 <= mean_len <= 10:
        reasons.append(f"mean_word_len={mean_len:.1f}")
    for sym in ("#", "..."):
        ratio = text.count(sym) / max(len(words), 1)
        if ratio > 0.1:
            reasons.append(f"symbol_ratio[{sym}]={ratio:.2f}")
    if lines and sum(ln.lstrip().startswith(("-", "*", "•")) for ln in lines) / len(lines) > 0.9:
        reasons.append("bullet_lines>0.9")
    if lines and sum(ln.rstrip().endswith(("...", "…")) for ln in lines) / len(lines) > 0.3:
        reasons.append("ellipsis_lines>0.3")
    alpha = sum(bool(re.search(r"[A-Za-z]", w)) for w in words) / max(len(words), 1)
    if alpha < 0.8:
        reasons.append(f"alpha_words={alpha:.2f}")
    if len(STOP_WORDS & {w.lower().strip(".,;:") for w in words}) < 2:
        reasons.append("stop_words<2")
    return reasons

EMAIL = re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.-]+\b")
IPV4 = re.compile(r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b")

def scrub(text):
    text, n_email = EMAIL.subn("<EMAIL>", text)
    text, n_ip = IPV4.subn("<IP>", text)
    return text, {"email": n_email, "ipv4": n_ip}
```

Output on five synthetic documents (an ordinary paragraph repeated three times, an SEO hashtag page, a 60-line bullet listing ending in ellipses, a page of numbers, and a one-line "Click here" page), then on one sentence with PII:

```text
prose    words= 81  KEEP
seo      words= 72  DROP symbol_ratio[#]=0.33, stop_words<2
listing  words=240  DROP mean_word_len=2.5, symbol_ratio[...]=0.25, bullet_lines>0.9, ellipsis_lines>0.3, alpha_words=0.25, stop_words<2
table    words= 82  DROP alpha_words=0.02
short    words=  4  DROP word_count=4, stop_words<2

('Contact <EMAIL> or <EMAIL>; server <IP> failed, version 10.2.3 is fine.', {'email': 2, 'ipv4': 1})
```

Returning every failed rule, rather than a boolean, is what makes the filter auditable: the per-rule counts over a sample tell you which rule removes how many tokens, which is how FineWeb discovered that C4's terminal-punctuation rule alone removed 30% of tokens.
The `prose` document passes although it is the same sentence three times; catching that is the job of the separate repetition-removal rules for duplicated lines, paragraphs and $n$-grams.
The IPv4 pattern leaves the three-part version string alone, but a four-part version such as `10.2.3.4` would be scrubbed; every regex PII rule has false positives of this kind, so measure them on a labelled sample.

### Example 4: sizing the dedup shuffle

```python
n = 2_000_000_000          # documents after filtering, assumed
perms, bands = 112, 14     # FineWeb configuration
print(n * perms * 8 / 1e12, n * perms * 4 / 1e12)   # signature TB at 64-bit and 32-bit
print(n * bands, n * bands * 16 / 1e9)               # band records and GB at 16 bytes each
print(n * (n - 1) / 2)                               # pairs an all-pairs scan would compare
```

```text
signatures 64-bit: 1.79 TB, 32-bit: 0.90 TB
band records to shuffle: 2.80e+10, about 448 GB
all-pairs comparisons avoided: 2.00e+18
```

Signatures need not be kept after banding unless candidates are verified, and many pipelines store 32-bit hashes to halve them.
The band shuffle is the dominant network cost, and its partition key is the band hash, which is uniform, so skew comes only from giant duplicate clusters such as boilerplate pages repeated millions of times.
Handle those by exact-dedup first (it collapses identical copies cheaply) and by capping bucket size before emitting candidate pairs, since a bucket with $m$ documents emits $m(m-1)/2$ pairs.

## Pitfalls

- Treating each filter as obviously correct and never measuring its effect with a small training run; FineWeb's global dedup made data worse.
- Discarding filter decisions instead of logging them, so no one can answer what a rule removed or re-run with a new threshold.
- Running near-duplicate detection before exact deduplication, so giant identical clusters blow up LSH buckets and candidate-pair counts.
- Emitting all pairs from an LSH bucket without a size cap, which is quadratic in the bucket size.
- Using unseeded or platform-dependent hash functions for MinHash, which makes dedup non-reproducible across runs and engines.
- Expecting MinHash to catch paraphrases or translations; it measures shingle overlap only.
- Scrubbing PII with regex alone and calling the corpus clean; names and addresses need NER, and regexes have false positives.
- Applying safety word lists that disproportionately remove text from minority dialects and communities.
- Skipping decontamination, or running it only once, so later benchmarks are contaminated.
- Losing the mapping from training shards back to source documents, which makes takedowns and license audits impossible.
- Changing the extractor or tokenizer version mid-corpus without recording it, so shards are silently inconsistent.

## Interview questions

> [!question]- mlde-llmdata-minhash-why | Why does MinHash estimate Jaccard similarity?
> Under a random permutation, the minimum element of two sets coincides with probability equal to their Jaccard similarity.
> Averaging agreement over $k$ independent hashes estimates it with standard error $\sqrt{J(1-J)/k}$.

> [!question]- mlde-llmdata-lsh-threshold | How do the number of bands b and rows r shape LSH candidate selection?
> A pair with similarity $s$ becomes a candidate with probability $1 - (1 - s^r)^b$, an S-curve with threshold near $(1/b)^{1/r}$.
> More rows raise and sharpen the threshold; more bands lower it and raise recall.

> [!question]- mlde-llmdata-why-lsh | Why not compute exact Jaccard for all document pairs?
> Two billion documents give about $2 \times 10^{18}$ pairs, which is infeasible.
> LSH turns the problem into a shuffle by band hash, so only documents sharing a band are ever compared.

> [!question]- mlde-llmdata-exact-first | Why run exact deduplication before MinHash?
> Exact dedup is one cheap hash group-by and collapses identical copies.
> Left in, those copies create giant LSH buckets whose candidate pairs grow quadratically.

> [!question]- mlde-llmdata-dedup-scope | FineWeb tried global deduplication across all snapshots and abandoned it. Why?
> It removed up to 90% of older snapshots, and what survived was lower quality, so models trained worse.
> Per-snapshot dedup kept more good content that legitimately recurs across crawls; dedup scope is a measured hyperparameter.

> [!question]- mlde-llmdata-paraphrase | Will MinHash dedup remove paraphrased or translated copies?
> No; it measures overlap of word or character shingles, and paraphrases share few.
> Semantic duplicates need embedding similarity, at much higher cost.

> [!question]- mlde-llmdata-heuristic-vs-model | Heuristic rules or a quality classifier for filtering web text?
> Use both: heuristics are cheap, explainable and catch obvious junk; classifiers select for a target notion of quality.
> Classifiers cost GPU hours and inherit the biases of their reference data, so heuristics run first.

> [!question]- mlde-llmdata-pii | What are the limits of regex PII scrubbing?
> It catches structured identifiers such as emails and IPs but misses names and addresses, and it has false positives such as version strings.
> Combine it with NER for free-text entities and measure both on a labelled sample.

> [!question]- mlde-llmdata-decontam | How do you decontaminate a corpus against benchmarks?
> Build the set of long $n$-grams (GPT-3 used 13-grams) from every evaluation set and anti-join the corpus against it.
> Keep documents addressable by id so it can re-run whenever a new benchmark is adopted.

> [!question]- mlde-llmdata-provenance | What provenance should every document carry through the pipeline?
> Source, snapshot, URL and license, the version of every stage that touched it, each filter decision, and its final shard and offset.
> That makes takedowns, license audits and threshold changes answerable without re-crawling.

## Further reading

- Guilherme Penedo et al., "The FineWeb Datasets: Decanting the Web for the Finest Text Data at Scale", NeurIPS 2024 Datasets and Benchmarks, [arXiv:2406.17557](https://arxiv.org/abs/2406.17557) - the most complete public ablation of every stage.
- Jack Rae et al., "Scaling Language Models: Methods, Analysis and Insights from Training Gopher", 2021, appendix A, [arXiv:2112.11446](https://arxiv.org/abs/2112.11446) - the MassiveText pipeline and quality rules.
- Katherine Lee et al., "Deduplicating Training Data Makes Language Models Better", ACL 2022, [arXiv:2107.06499](https://arxiv.org/abs/2107.06499) - exact substring and near-duplicate removal.
- Andrei Broder, "On the Resemblance and Containment of Documents", 1997 - the origin of MinHash.
- Jure Leskovec, Anand Rajaraman and Jeffrey Ullman, *Mining of Massive Datasets*, ch. 3 - shingling, MinHash and LSH banding with proofs.
- Guillaume Wenzek et al., "CCNet: Extracting High Quality Monolingual Datasets from Web Crawl Data", LREC 2020 - language identification and perplexity filtering.
- Sang Michael Xie et al., "DoReMi: Optimizing Data Mixtures Speeds Up Language Model Pretraining", NeurIPS 2023.
- [Deduplication and Late-Arriving Data](../07-Ingestion-and-Integration/11-Deduplication-and-Late-Arriving-Data.md) - exact dedup in ordinary pipelines.
- [Unstructured Data Processing](03-Unstructured-Data-Processing.md) - extraction from PDFs, images and audio that feed the same pipeline.

## Related in the library

- [Pretraining and Scaling Laws](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/13-Agentic-AI/Agentic_AI_Zero_to_Godhood/Volume_01_LLM_Foundations/Chapter_04_Pretraining_and_Scaling_Laws.md) - why data quality and quantity drive loss, with an overview of the curation stages.
- [Distributed Web Crawler](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/02-Case-Studies/07-Distributed-Web-Crawler/design.md) - the crawl frontier and SimHash fingerprinting that produce the raw input.
- [High Throughput Data Loaders and Storage IO](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_10_AI_Infrastructure_on_Cloud/Chapter_07_High_Throughput_Data_Loaders_and_Storage_IO.md) - streaming packed shards to accelerators.
- [The-Data-Scientist: Text Preprocessing and Tokenization](https://github.com/shreejitverma/The-Data-Scientist/blob/main/12-Natural-Language-Processing/01-Text-Preprocessing-and-Tokenization.md) - tokenization and text normalization from the modeler's side.
- [The-Data-Scientist: LLMs for Data Scientists](https://github.com/shreejitverma/The-Data-Scientist/blob/main/12-Natural-Language-Processing/08-LLMs-for-Data-Scientists.md) - using LLMs in analysis rather than building their training data.
