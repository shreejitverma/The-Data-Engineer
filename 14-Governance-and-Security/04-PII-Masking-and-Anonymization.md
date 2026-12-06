---
type: concept
track: [platform, pipelines, analytics]
tier: core
status: solid
prereqs: [access-control-and-row-and-column-security]
est_hours: 2
aliases: [PII, Personal data, Pseudonymization, Tokenization, k-anonymity, l-diversity, Differential privacy, De-identification]
sources: [GDPR Article 4 definitions (1) and (5) https://gdpr-info.eu/art-4-gdpr/, GDPR Recital 26 https://gdpr-info.eu/recitals/no-26/, Presidio documentation https://presidio.dataprivacystack.org/, Sweeney - k-Anonymity - A Model for Protecting Privacy - IJUFKS 10(5) 2002, Sweeney - Simple Demographics Often Identify People Uniquely - Carnegie Mellon Data Privacy Working Paper 3 (2000), Machanavajjhala et al. - l-Diversity - Privacy Beyond k-Anonymity - ACM TKDD 1(1) 2007, Dwork and Roth - The Algorithmic Foundations of Differential Privacy (2014), Narayanan and Shmatikov - Robust De-anonymization of Large Sparse Datasets - IEEE S&P 2008, BigQuery documentation - Column data masking https://docs.cloud.google.com/bigquery/docs/column-data-masking-intro, Examples executed on DuckDB v2.0.1 and Python 3 and numpy (seed 7)]
---

# PII, Masking and Anonymization

> [!IMPORTANT]
> This note is engineering guidance, not legal advice.
> Whether a dataset counts as personal, pseudonymous or anonymous under a given law is a legal determination; involve your privacy or legal team.

## TL;DR

- Personally identifiable information is broader than names and emails: quasi-identifiers such as ZIP code, birth date and sex, combined, single out most people, and Sweeney estimated in 2000 that 87 percent of the US population was likely unique on 5-digit ZIP, sex and date of birth.
- Classification combines automatic detection (patterns, dictionaries, checksums, NER models, value sampling) with human confirmation, and propagates along lineage; no detector finds everything.
- Masking hides values from some readers, tokenization replaces values with surrogates that a vault can reverse, keyed hashing (HMAC) gives joinable irreversible pseudonyms, and unkeyed hashing of emails or phone numbers is reversible by enumeration in seconds to hours.
- Under GDPR, pseudonymized data is still personal data (Article 4(5), Recital 26); only data from which a person is no longer identifiable by means reasonably likely to be used is anonymous.
- k-anonymity guarantees each record hides among k others on quasi-identifiers but leaks sensitive values when a class is homogeneous; differential privacy instead bounds what any query result reveals about one person, at the cost of calibrated noise controlled by $\varepsilon$.

## Learning objectives

- Classify PII and sensitive data automatically and manually, and keep classifications current.
- Compare masking, tokenization, pseudonymization and hashing, and choose among them for a use case.
- Explain k-anonymity, check it in SQL, and explain its weaknesses.
- Explain differential privacy at a practical level, including the privacy budget and the noise it adds.

## Core concepts

### What counts as sensitive

GDPR defines personal data as any information relating to an identified or identifiable natural person, identifiable directly or indirectly, for example by a name, an identification number, location data or an online identifier.
For pipeline design it helps to split attributes into four groups:

| Group | Examples | Risk |
| :--- | :--- | :--- |
| Direct identifiers | name, email, phone, national ID, account number, device ID | identify a person on their own |
| Quasi-identifiers | ZIP code, birth date, sex, job title, timestamps, location traces | identify a person in combination or with outside data |
| Sensitive attributes | health, religion, sexual orientation, biometrics, precise location, financial details | harmful if linked to a person; special categories in GDPR and protected classes elsewhere |
| Non-personal | aggregates over large groups, product catalog | low, unless groups are small |

Quasi-identifiers are the trap.
Removing names and emails while keeping birth date and ZIP code leaves most records unique, and outside datasets (voter rolls, social media) re-identify them.
Narayanan and Shmatikov showed in 2008 that even sparse behavioral data (a handful of movie ratings with dates) re-identifies individuals in an "anonymized" release.

### Classifying sensitive data

Classification has to be automatic to keep up and manual to be trusted:

- **Name and metadata rules**: column names like `email` or `ssn`; cheap, but miss renamed copies such as `contact`.
- **Value patterns and checksums**: regular expressions plus validation such as the Luhn check for card numbers, sampled from column values.
- **Dictionaries and NER models** for free text, where names and addresses hide in notes and descriptions.
- **Lineage propagation**: a tag on a source column flows to every column derived from it, as shown in [Metadata Management and Data Catalogs](02-Metadata-Management-and-Data-Catalogs.md).
- **Steward confirmation**: tools suggest, owners confirm or reject, and the decision is recorded.

Presidio, an open-source toolkit now maintained as a community project, is a typical detector: its analyzer combines named entity recognition, regular expressions, rule-based logic and checksums with surrounding context, and its own documentation warns that automated detection gives no guarantee of finding all sensitive information.
Treat classification coverage as a measured metric, and default unknown free-text fields to sensitive.

### De-identification techniques

```mermaid
flowchart TB
    R[Raw personal data] --> M[Masking: hide or partially show per reader]
    R --> T[Tokenization: random surrogate, vault maps back]
    R --> K[Keyed hash or HMAC: deterministic surrogate, no way back without the key]
    R --> H[Unkeyed hash: deterministic, reversible by enumeration]
    R --> G[Generalization and suppression: coarser quasi-identifiers]
    R --> DP[Differential privacy: noisy aggregates only]
    M --> P1[Still personal data]
    T --> P1
    K --> P1
    H --> P1
    G --> P2[Possibly anonymous, if re-identification is not reasonably likely]
    DP --> P2
```

| Technique | Reversible | Joinable across tables | Typical use | Main risk |
| :--- | :--- | :--- | :--- | :--- |
| Dynamic masking | yes, for privileged readers | only for privileged readers | analysts see partial values in the warehouse | masks applied outside the engine leak via exports |
| Static masking or redaction | no | no | test and development copies | breaks realistic testing; free text still leaks |
| Tokenization (vault) | yes, via the vault | yes, if deterministic tokens | payment card numbers, regulated identifiers, erasure by deleting the vault entry | the vault becomes a high-value target and a dependency |
| Format-preserving encryption | yes, with the key | yes | legacy systems needing the original format | key management; weaker if misused |
| Keyed hash (HMAC with a secret key) | no | yes | pseudonymous join keys across datasets | key leak turns it into an unkeyed hash |
| Unkeyed hash (SHA-256 of an email) | effectively yes, by enumeration | yes | almost never acceptable as protection | dictionary and enumeration attacks |
| Generalization and suppression | no | weakened | statistical releases, k-anonymity | utility loss; attribute disclosure |
| Differential privacy | no | no (aggregates only) | published statistics, analytics on sensitive populations | utility loss for small groups; budget accounting |

Pseudonymization in GDPR's sense (Article 4(5)) is processing so that data can no longer be attributed to a person without additional information that is kept separately and protected; tokenization and keyed hashing with a separately held key are the engineering forms of it.
Recital 26 says pseudonymized data that could be attributed to a person using additional information is still information on an identifiable person, and that anonymity is judged against all means reasonably likely to be used, considering cost, time and available technology.
The practical consequence: pseudonymization reduces risk and is encouraged, but the dataset stays in scope of access control, retention and data subject rights.

Crypto-shredding, where each person's data is encrypted with a per-person key and erasure deletes the key, is covered in [Data Retention and Deletion](06-Data-Retention-and-Deletion.md).

### k-anonymity and its weaknesses

A release is k-anonymous (Sweeney, 2002) if every record is indistinguishable from at least $k - 1$ others on the quasi-identifiers.
It is achieved by generalization (5-digit ZIP to 3-digit prefix, exact age to a 10-year band) and suppression (dropping records in classes smaller than k).
Its weaknesses are well understood:

- **Homogeneity attack**: if everyone in a class has the same sensitive value, knowing someone is in the class reveals it; l-diversity (Machanavajjhala et al., 2007) requires at least l distinct sensitive values per class.
- **Background knowledge**: an attacker who knows a neighbor does not have diabetes can narrow a diverse class.
- **Skewness and similarity**: classes whose values are all "serious illnesses" leak meaning even if distinct; t-closeness bounds the distance between a class's distribution and the overall one.
- **Choice of quasi-identifiers**: any attribute you did not list as a quasi-identifier is a free channel for linkage.
- **Composition**: two separately k-anonymous releases of overlapping data can be intersected to single people out.

k-anonymity remains a useful measurable check before releasing record-level data, but it is not a guarantee.

### Differential privacy at a practical level

Differential privacy (Dwork and Roth, 2014) is a property of an algorithm, not of a dataset: a mechanism is $\varepsilon$-differentially private if adding or removing any one person changes the probability of any output by at most a factor of $e^{\varepsilon}$.
Whatever an attacker knows, the output reveals little about whether any individual was in the data.

The Laplace mechanism achieves it for numeric queries by adding noise drawn from a Laplace distribution with scale $b = \Delta f / \varepsilon$, where the sensitivity $\Delta f$ is the most one person can change the result (1 for a count).
The expected absolute error is $b$, and 95 percent of releases are within $b \ln 20 \approx 3b$ of the truth.

Practical consequences for data engineers:

- **Smaller $\varepsilon$ means more privacy and more noise**; a count of 1,284 is useful at $\varepsilon = 1$ (typical error 1) and useless for small groups at $\varepsilon = 0.01$ (typical error 100).
- **Budgets compose**: answering $k$ queries at $\varepsilon$ each spends $k\varepsilon$ under basic composition, so a DP system must account for every query and refuse once the budget is spent.
- **Bound sensitivity**: sums need each person's contribution clipped to a maximum, or one outlier sets the noise scale.
- **Aggregates only**: DP releases statistics, not record-level tables, which suits published dashboards and data sharing but not operational use.
- **Use vetted libraries** rather than writing mechanisms by hand; floating-point and composition mistakes silently break the guarantee.
  The US Census Bureau used differential privacy for 2020 Census data products, the best-known production deployment.

## Worked examples

### Example 1: unkeyed hashes are not anonymous

A "pseudonymized" export replaces phone numbers with their SHA-256 hashes.
An attacker who knows the numbers come from one exchange enumerates the space (Python 3 standard library):

```python
import hashlib
import hmac
import secrets
import time

customers = ["+14155550123", "+14155557788", "+14155554242"]
exported = {hashlib.sha256(p.encode()).hexdigest() for p in customers}

start = time.perf_counter()
lookup = {}
for n in range(10_000):
    phone = f"+1415555{n:04d}"
    lookup[hashlib.sha256(phone.encode()).hexdigest()] = phone
recovered = sorted(lookup[h] for h in exported if h in lookup)
elapsed = time.perf_counter() - start
print(f"candidates hashed: {len(lookup)}; recovered {len(recovered)}/{len(exported)}: {recovered}")
print(f"elapsed on this laptop: {elapsed:.3f} s")

key = secrets.token_bytes(32)
exported_keyed = {hmac.new(key, p.encode(), hashlib.sha256).hexdigest() for p in customers}
recovered_keyed = [h for h in exported_keyed if h in lookup]
print(f"keyed export: recovered {len(recovered_keyed)}/{len(exported_keyed)} without the key")

print(f"full NANP-sized space: {10**10:,} candidates, about "
      f"{10**10 / len(lookup) * elapsed / 3600:.1f} hours single-threaded at the rate above")
```

```text
candidates hashed: 10000; recovered 3/3: ['+14155550123', '+14155554242', '+14155557788']
elapsed on this laptop: 0.007 s
keyed export: recovered 0/3 without the key
full NANP-sized space: 10,000,000,000 candidates, about 2.1 hours single-threaded at the rate above
```

Every hashed number was recovered in milliseconds.
A second run measured 0.012 seconds and extrapolated 3.3 hours for the whole 10-digit space, so even every possible North American number falls to a single Python process in hours, and far faster with optimized code or GPUs.
The keyed hash (HMAC-SHA-256 with a secret key kept in a key management service) gives the same joinability with nothing recoverable without the key, which is why keyed hashing or tokenization, never plain hashing, is the pseudonymization primitive.

### Example 2: measuring k-anonymity and l-diversity in SQL

Ten patient records with quasi-identifiers ZIP, age and sex, and a sensitive diagnosis (DuckDB v2.0.1):

```sql
CREATE TABLE patients AS SELECT * FROM (VALUES
  (1, '02139', 34, 'F', 'asthma'),
  (2, '02139', 36, 'F', 'flu'),
  (3, '02138', 31, 'F', 'asthma'),
  (4, '02141', 52, 'M', 'diabetes'),
  (5, '02142', 57, 'M', 'diabetes'),
  (6, '02141', 55, 'M', 'diabetes'),
  (7, '02139', 38, 'M', 'flu'),
  (8, '02138', 33, 'M', 'hiv'),
  (9, '02134', 71, 'F', 'cancer'),
  (10,'02138', 35, 'M', 'flu')
) t(patient_id, zip, age, sex, diagnosis);
CREATE VIEW generalized AS
SELECT left(zip, 3) || '**' AS zip3, (age // 10) * 10 || '-' || (age // 10) * 10 + 9 AS age_band, sex, diagnosis
FROM patients;

SELECT 'raw (zip, age, sex)' AS release, MIN(n) AS k, COUNT(*) AS classes, COUNT(*) FILTER (WHERE n = 1) AS unique_people
FROM (SELECT COUNT(*) AS n FROM patients GROUP BY zip, age, sex)
UNION ALL
SELECT 'generalized (zip3, age band, sex)', MIN(n), COUNT(*), COUNT(*) FILTER (WHERE n = 1)
FROM (SELECT COUNT(*) AS n FROM generalized GROUP BY zip3, age_band, sex)
ORDER BY release DESC;
```

| release | k | classes | unique_people |
| :--- | ---: | ---: | ---: |
| raw (zip, age, sex) | 1 | 10 | 10 |
| generalized (zip3, age band, sex) | 1 | 4 | 1 |

On the raw quasi-identifiers every patient is unique, so dropping `patient_id` alone protects nobody.
Generalization collapses ten classes to four, but one person is still alone.
The class view shows why, and shows a second problem:

```sql
SELECT zip3, age_band, sex, COUNT(*) AS k, COUNT(DISTINCT diagnosis) AS l_distinct,
       list(diagnosis ORDER BY diagnosis) AS diagnoses
FROM generalized
GROUP BY zip3, age_band, sex
ORDER BY zip3, age_band, sex;
```

| zip3 | age_band | sex | k | l_distinct | diagnoses |
| :--- | :--- | :--- | ---: | ---: | :--- |
| 021** | 30-39 | F | 3 | 2 | [asthma, asthma, flu] |
| 021** | 30-39 | M | 3 | 2 | [flu, flu, hiv] |
| 021** | 50-59 | M | 3 | 1 | [diabetes, diabetes, diabetes] |
| 021** | 70-79 | F | 1 | 1 | [cancer] |

Suppressing the singleton class gives a 3-anonymous release:

```sql
WITH sized AS (SELECT *, COUNT(*) OVER (PARTITION BY zip3, age_band, sex) AS k FROM generalized)
SELECT COUNT(*) FILTER (WHERE k >= 2) AS released_rows,
       COUNT(*) FILTER (WHERE k < 2)  AS suppressed_rows,
       MIN(k) FILTER (WHERE k >= 2)   AS k_of_release
FROM sized;
```

| released_rows | suppressed_rows | k_of_release |
| ---: | ---: | ---: |
| 9 | 1 | 3 |

The release is 3-anonymous and still leaks: the 50-59 male class has one distinct diagnosis, so anyone who knows a man in his fifties from 021xx is in the dataset learns he has diabetes.
That is the homogeneity attack, and the `l_distinct` column is the l-diversity check that catches it; this release fails 2-diversity.
All outputs were identical on two runs.

### Example 3: the Laplace mechanism and the privacy budget

A counting query (true answer 1,284) released with Laplace noise at four privacy levels, 100,000 simulated releases each (numpy, seed 7):

```python
import numpy as np

rng = np.random.default_rng(7)
true_count = 1_284
sensitivity = 1
trials = 100_000

print(f"{'epsilon':>8} {'scale b':>8} {'mean abs error':>15} {'95th pct abs error':>19} {'one release':>12}")
for eps in (0.01, 0.1, 1.0, 10.0):
    b = sensitivity / eps
    noise = rng.laplace(0.0, b, trials)
    one = true_count + rng.laplace(0.0, b)
    print(f"{eps:>8} {b:>8.1f} {np.mean(np.abs(noise)):>15.2f} {np.percentile(np.abs(noise), 95):>19.2f} {one:>12.1f}")

k, eps = 20, 0.5
print(f"{k} queries at epsilon {eps} each -> total budget {k * eps} under basic composition")
```

```text
 epsilon  scale b  mean abs error  95th pct abs error  one release
    0.01    100.0           99.83              299.34       1333.3
     0.1     10.0            9.92               29.71       1291.0
     1.0      1.0            1.00                2.99       1283.9
    10.0      0.1            0.10                0.30       1283.8
20 queries at epsilon 0.5 each -> total budget 10.0 under basic composition
```

The simulated errors match the theory: mean absolute error $b = 1/\varepsilon$ and a 95th percentile of $b \ln 20$ (299.6, 29.96, 3.00 and 0.30).
At $\varepsilon = 1$ the count is accurate to about one person, which is fine for a cohort of 1,284 and destructive for a cohort of 5.
The last line is the operational catch: twenty modest queries spend a budget of 10, at which point the guarantee is weak, so DP systems must meter queries per dataset.

## Pitfalls

- Treating removal of names and emails as anonymization while quasi-identifiers remain.
- Hashing emails or phone numbers without a secret key and calling the result anonymous.
- Storing the HMAC key or token vault next to the pseudonymized data, which defeats the separation GDPR's definition requires.
- Classifying by column name only and missing renamed copies and free-text fields.
- Checking k-anonymity without checking diversity of sensitive attributes in each class.
- Releasing several k-anonymous views of the same data, which can be intersected.
- Hand-rolling differential privacy, ignoring sensitivity clipping or composition.
- Calling pseudonymized data "anonymous" in documentation, which leads teams to skip retention and erasure for it.

## Interview questions

> [!question]- gov-pii-quasi | Why is dropping names, emails and IDs not enough to anonymize a dataset?
> Quasi-identifiers such as ZIP code, birth date and sex combine to single out most people.
> Sweeney estimated that 87 percent of the US population was likely unique on those three attributes.
> Outside datasets then link the unique records back to names.

> [!question]- gov-pii-hash | Why is SHA-256 of an email address not anonymization?
> The input space is guessable, so an attacker hashes candidate emails or phone numbers and matches them.
> In the worked example every hashed phone number in an exchange was recovered in milliseconds.
> Use a keyed hash with a secret key held separately, or tokenization.

> [!question]- gov-pii-pseudo-vs-anon | What is the difference between pseudonymization and anonymization under GDPR?
> Pseudonymized data can be re-attributed with additional information kept separately, so it remains personal data.
> Anonymous data cannot be linked to a person by any means reasonably likely to be used, and falls outside GDPR.
> Most engineering techniques produce pseudonymous data, not anonymous data.

> [!question]- gov-pii-tokenization-vs-hmac | When would you choose tokenization over a keyed hash?
> Tokenization when authorized processes must recover the original value, such as card numbers for refunds, or when erasure by deleting a vault mapping is useful.
> A keyed hash when you only need a stable, joinable pseudonym and never the original.
> Tokenization adds a vault that must be secured and kept available.

> [!question]- gov-pii-k-anon | What does k-anonymity guarantee, and what does it not?
> Every record shares its quasi-identifier values with at least k minus one others, so it cannot be singled out on those attributes.
> It does not stop attribute disclosure when a class's sensitive values are identical, linkage on unlisted attributes, or intersection of multiple releases.
> l-diversity and t-closeness address some of these.

> [!question]- gov-pii-dp | Explain differential privacy and epsilon to a product manager.
> The published statistic barely changes whether or not any one person is in the data, so it reveals little about any individual.
> Epsilon controls the trade: smaller epsilon adds more noise for more privacy.
> Every query spends budget, so the number of questions is limited.

> [!question]- gov-pii-laplace | For a count query at epsilon 1, how much noise does the Laplace mechanism add?
> Laplace noise with scale 1 divided by epsilon, so scale 1 here.
> The mean absolute error is about 1 and 95 percent of releases are within about 3 of the truth.
> Fine for large cohorts, destructive for very small ones.

> [!question]- gov-pii-classification | How do you keep PII classification current in a large warehouse?
> Combine name rules, sampled value patterns with checksums and NER for free text, then propagate confirmed tags along lineage.
> Stewards confirm suggestions, and coverage is measured as a metric.
> Unknown free-text fields default to sensitive.

## Further reading

- GDPR [Article 4](https://gdpr-info.eu/art-4-gdpr/) definitions (1) personal data and (5) pseudonymisation, and [Recital 26](https://gdpr-info.eu/recitals/no-26/) on anonymous information.
- Latanya Sweeney, "k-Anonymity: A Model for Protecting Privacy", International Journal of Uncertainty, Fuzziness and Knowledge-Based Systems 10(5), 2002.
- Ashwin Machanavajjhala et al., "l-Diversity: Privacy Beyond k-Anonymity", ACM TKDD 1(1), 2007.
- Cynthia Dwork and Aaron Roth, The Algorithmic Foundations of Differential Privacy, Foundations and Trends in Theoretical Computer Science, 2014.
- Arvind Narayanan and Vitaly Shmatikov, "Robust De-anonymization of Large Sparse Datasets", IEEE Symposium on Security and Privacy, 2008.
- [Presidio](https://presidio.dataprivacystack.org/) - open-source PII detection and anonymization.
- [Privacy Regulations for Data Engineers](05-Privacy-Regulations-for-Data-Engineers.md) - the obligations these techniques help meet.

## Related in the library

- [The-Distinguished-Engineer: Structured Log Redaction and Preventing PII and Token Leaks](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/15-API-Authorization-and-OWASP-Security/Structured-Log-Redaction-and-Preventing-PII-and-Token-Leaks.md) - keeping PII and secrets out of application logs.
- [The-Data-Scientist: Privacy-Preserving Data Science](https://github.com/shreejitverma/The-Data-Scientist/blob/main/17-ML-in-Production/07-Privacy-Preserving-Data-Science.md) - privacy techniques applied to analysis and model training; this note covers protecting data inside the platform.
