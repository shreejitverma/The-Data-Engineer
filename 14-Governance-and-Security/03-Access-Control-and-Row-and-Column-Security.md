---
type: concept
track: [platform, pipelines, analytics]
tier: core
status: solid
prereqs: [data-governance-fundamentals]
est_hours: 2
aliases: [Row-level security, RLS, Column-level security, Dynamic data masking, Tag-based access control, Least privilege]
sources: [Snowflake documentation - Access control best practices https://docs.snowflake.com/en/user-guide/security-access-control-considerations, Snowflake documentation - CREATE ROW ACCESS POLICY https://docs.snowflake.com/en/sql-reference/sql/create-row-access-policy, Snowflake documentation - Tag-based masking policies https://docs.snowflake.com/en/user-guide/tag-based-masking-policies, Snowflake documentation - ALTER TABLE https://docs.snowflake.com/en/sql-reference/sql/alter-table, BigQuery documentation - Row-level security https://docs.cloud.google.com/bigquery/docs/managing-row-level-security, BigQuery documentation - Column data masking https://docs.cloud.google.com/bigquery/docs/column-data-masking-intro, Databricks documentation - Row filters and column masks https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/manually-apply, NIST SP 800-162 Guide to Attribute Based Access Control (2014), Examples executed on DuckDB v2.0.1]
---

# Access Control and Row and Column Security

## TL;DR

- Warehouses grant privileges on a hierarchy of securables (catalog or database, schema, table or view, column) to roles, and roles to users and service accounts; never grant to individual users.
- Role design separates access roles (bundles of privileges on objects) from functional roles (job functions that inherit access roles), so a new analyst gets one role and an audit reads one hierarchy.
- Row-level security filters rows per principal with a policy, usually through an entitlement mapping table; column-level security hides or masks columns per principal, ideally driven by classification tags so a new PII column is protected the moment it is tagged.
- Pipelines run as dedicated service principals with least privilege: read their sources, write only their own schemas, no human logins, short-lived credentials.
- Access must be audited continuously: direct user grants, unused and expired grants, owners that are service accounts, and paths that bypass the secure view are the usual findings.

## Learning objectives

- Compare RBAC, ABAC and tag-based access control as they appear in warehouses and lakehouses.
- Implement row-level security and column masking, natively and with secure views.
- Manage service accounts and least privilege for pipelines.
- Audit access grants and usage.

## Core concepts

### Recap and scope

Role-based access control (RBAC) grants permissions to roles and roles to principals; attribute-based access control (ABAC) decides from attributes of the principal, the resource and the context, as NIST SP 800-162 defines; relationship-based models (Zanzibar) decide from a graph of relationships.
Those models, OAuth and IAM policy evaluation, and PostgreSQL row-level security for application tenancy are covered in The-Distinguished-Engineer notes linked at the end; this note covers how the same ideas are applied to analytical data in warehouses and lakehouses.

### The privilege model of a warehouse

```mermaid
flowchart TB
    U1[analyst alice] --> FR1[Functional role: analyst_emea]
    U2[analyst bob] --> FR1
    SA[service principal: etl_orders] --> FR2[Functional role: pipeline_orders]
    FR1 --> AR1[Access role: analytics_read]
    FR1 --> AR2[Access role: orders_emea_read]
    FR2 --> AR3[Access role: raw_payments_read]
    FR2 --> AR4[Access role: analytics_orders_write]
    AR1 --> S1[(schema analytics: USAGE, SELECT on views)]
    AR2 --> V1[(view orders_secure)]
    AR3 --> T1[(raw.payments: SELECT)]
    AR4 --> T2[(analytics.orders: INSERT, UPDATE)]
```

- **Securables form a hierarchy.**
  To read a table you typically need usage on its catalog or database and schema plus select on the table; a missing usage grant is the most common "permission denied" in practice.
- **Grant to roles, not users.**
  Direct user grants cannot be reviewed as a set, survive role changes, and are invisible in role-based audits.
- **Access roles and functional roles.**
  Access roles bundle privileges on a set of objects (read the analytics schema, write the orders table); functional roles represent jobs (EMEA analyst, orders pipeline) and inherit access roles.
  Snowflake's access control guidance recommends this two-layer hierarchy, and the pattern applies to any engine with role inheritance.
- **Ownership is a privilege.**
  The owner of an object can usually grant access to it; owners should be administrative or deployment roles, not individual users or long-lived shared service accounts.

### From RBAC to tag-based control

Pure RBAC scales poorly for sensitive columns: every new PII column needs new grants on every role that should or should not see it.
Tag-based access control, a practical form of ABAC, inverts this:

1. Columns get classification tags (`pii.email`, `confidential.salary`), set by stewards or propagated through lineage as in [Metadata Management and Data Catalogs](02-Metadata-Management-and-Data-Catalogs.md).
2. A policy is attached to the tag once: "values tagged `pii.email` are masked unless the principal has the `pii_reader` attribute".
3. Every tagged column, now and in future tables, is governed by that policy.

Snowflake attaches masking policies to tags (tag-based masking, Enterprise Edition and above), BigQuery attaches data policies to policy tags in a taxonomy, and Databricks Unity Catalog offers ABAC policies that apply filters and masks based on governed tags at the catalog or schema level.
The cost is a dependency on classification quality: an untagged column is unprotected, so classification coverage becomes a security metric.

### Row-level security

Row-level security (RLS) returns only the rows a principal is entitled to, so one table can serve many audiences: regional managers, franchisees, tenants of a data product.
Native implementations attach a predicate to the table that the engine adds to every query:

- **Snowflake**: `CREATE ROW ACCESS POLICY <name> AS (<arg> <type>) RETURNS BOOLEAN -> <expression>`, attached with `ALTER TABLE <table> ADD ROW ACCESS POLICY <name> ON (<column>)`.
- **BigQuery**: `CREATE ROW ACCESS POLICY <name> ON <table> GRANT TO (<principals>) FILTER USING (<predicate>)`; principals without any matching policy see no rows.
- **Databricks Unity Catalog**: a SQL UDF returning a boolean, attached with `ALTER TABLE <table> SET ROW FILTER <function> ON (<column>)`.

The scalable design is an **entitlement mapping table** (principal, allowed value) that the policy consults, so granting a manager a new region is a row insert, not a policy change.
RLS has costs: every query pays for the predicate (and for the mapping lookup), caching and materialized views must respect per-user results, and aggregates over filtered rows can still leak information through small counts.

### Column-level security and masking

Three mechanisms, from coarse to fine:

- **Column grants**: some engines allow `SELECT` on specific columns; simple, but queries using `SELECT *` fail for restricted users, and it does not scale with many roles.
- **Dynamic masking policies**: the column stays queryable, but its value is transformed at query time by a function of the principal: full value for privileged roles, partial (last four digits), hashed, or NULL for others.
  Snowflake uses `CREATE MASKING POLICY ... AS (val <type>) RETURNS <type> -> CASE ... END` set on a column or a tag; BigQuery offers masking rules (nullify, default value, SHA-256 hash, email mask and others) through data policies, and its documentation warns that unkeyed SHA-256 hashes are open to brute force on likely values; Databricks binds a mask UDF with `ALTER TABLE ... ALTER COLUMN ... SET MASK <function>`.
- **Static de-identification**: a separate copy with PII removed or tokenized, for environments where no one should see the raw values, such as development; see [PII, Masking and Anonymization](04-PII-Masking-and-Anonymization.md).

Masking design choices that matter:

- Preserve joinability when analysts need it (deterministic tokens or keyed hashes) and break it when they must not link records.
- Mask before the value leaves the engine; masking in the BI layer leaves the raw value in query results, caches and exports.
- Remember that masked columns can still be filtered on in some engines' semantics; test that predicates on a masked column do not reveal values through row counts.

### Secure views versus native policies

| | Secure views | Native policies |
| :--- | :--- | :--- |
| Portability | any engine with views | engine-specific syntax and edition requirements |
| Coverage | only queries through the view; direct table grants bypass it | every query on the table, including new tools |
| Maintenance | one view per audience shape, sprawl over time | one policy per rule, attached to tables or tags |
| Optimizer | some engines restrict optimizations on secure views to avoid leaks | engine-managed |

Views remain useful for engines without policies, but the base table must then be inaccessible to everyone except the view owner; a single direct grant on the base table defeats the design, which the audit in the worked examples catches.

### Service accounts and least privilege for pipelines

Pipelines are the most privileged principals in most platforms, and the least watched.
Principles:

- **One principal per pipeline or domain**, so a compromised or buggy job can damage only its own outputs and audit logs attribute every write.
- **Read sources, write own targets**: select on the schemas it consumes, insert and update only on the schemas it produces, no ownership of shared schemas, no grant privileges.
- **No human use**: service credentials are not used interactively; humans debug with their own, separately granted roles.
- **Short-lived credentials**: workload identity federation or OAuth client credentials with short tokens instead of long-lived passwords or keys; where keys are unavoidable, rotate them and store them in a secrets manager.
- **Separate environments**: development pipelines cannot write to production schemas, and production pipelines cannot read development data.

Secrets management and key hierarchies are owned by The-Distinguished-Engineer and linked from the section README.

### Auditing access

Grants drift: people change teams, contractors leave, projects end.
A recurring audit has three inputs (the grant graph, the access history, the classification of objects) and looks for:

- direct grants to users instead of roles;
- grants unused for a long period, which should be revoked;
- grants used after their intended expiry, or with no expiry for temporary access;
- privileged roles (ownership, grant option, account admin) held by too many principals or by service accounts;
- paths that bypass protections, such as select on a base table behind a secure view;
- access to tagged sensitive data by roles without a recorded purpose.

Periodic recertification asks each data owner to confirm the roles with access to their assets; the access history then shows whether the confirmation was accurate.

## Worked examples

### Example 1: row filtering and column masking with a secure view

DuckDB has no native row or masking policies, so this example (DuckDB v2.0.1) emulates the logic with a view, an entitlement mapping table and a session variable standing in for the current principal.
It shows the design; it is not a security boundary, since DuckDB does not enforce who may query the base table.

```sql
CREATE TABLE orders AS SELECT * FROM (VALUES
  (1, 'EMEA', 'alice@example.com', '4111111111111111', 120.00),
  (2, 'EMEA', 'bob@example.com',   '5500005555555559',  80.00),
  (3, 'AMER', 'carol@example.com', '340000000000009',   45.50),
  (4, 'APAC', 'dan@example.com',   '6011000000000004', 300.00)
) t(order_id, region, email, card_number, amount);
CREATE TABLE region_entitlements AS SELECT * FROM (VALUES
  ('emea_analyst', 'EMEA'), ('global_finance', 'EMEA'), ('global_finance', 'AMER'), ('global_finance', 'APAC')
) t(principal, region);
CREATE TABLE pii_readers AS SELECT * FROM (VALUES ('global_finance')) t(principal);

CREATE VIEW orders_secure AS
SELECT o.order_id, o.region,
       CASE WHEN getvariable('principal') IN (SELECT principal FROM pii_readers) THEN o.email
            ELSE regexp_replace(o.email, '^[^@]+', '***') END                        AS email,
       CASE WHEN getvariable('principal') IN (SELECT principal FROM pii_readers) THEN o.card_number
            ELSE '************' || right(o.card_number, 4) END                       AS card_number,
       o.amount
FROM orders o
WHERE o.region IN (SELECT region FROM region_entitlements WHERE principal = getvariable('principal'));
```

The same query as three principals:

```sql
SET VARIABLE principal = 'emea_analyst';
SELECT getvariable('principal') AS principal, * FROM orders_secure ORDER BY order_id;
```

| principal | order_id | region | email | card_number | amount |
| :--- | ---: | :--- | :--- | :--- | ---: |
| emea_analyst | 1 | EMEA | ***@example.com | ************1111 | 120.00 |
| emea_analyst | 2 | EMEA | ***@example.com | ************5559 | 80.00 |

```sql
SET VARIABLE principal = 'global_finance';
SELECT getvariable('principal') AS principal, * FROM orders_secure ORDER BY order_id;
```

| principal | order_id | region | email | card_number | amount |
| :--- | ---: | :--- | :--- | :--- | ---: |
| global_finance | 1 | EMEA | alice@example.com | 4111111111111111 | 120.00 |
| global_finance | 2 | EMEA | bob@example.com | 5500005555555559 | 80.00 |
| global_finance | 3 | AMER | carol@example.com | 340000000000009 | 45.50 |
| global_finance | 4 | APAC | dan@example.com | 6011000000000004 | 300.00 |

```sql
SET VARIABLE principal = 'intern';
SELECT getvariable('principal') AS principal, COUNT(*) AS visible_rows FROM orders_secure;
```

| principal | visible_rows |
| :--- | ---: |
| intern | 0 |

The intern has no entitlement rows, so the filter returns nothing: default deny falls out of the mapping-table design.
Granting a new region or PII access is a row insert in a governed table, which is auditable and does not touch the view.

### Example 2: the native equivalents (illustrative)

These statements follow the vendors' documented syntax and were not run here.
Snowflake, with a mapping table and a tag-based masking policy:

```sql
CREATE OR REPLACE ROW ACCESS POLICY orders_region_policy AS (order_region VARCHAR) RETURNS BOOLEAN ->
  IS_ROLE_IN_SESSION('GLOBAL_FINANCE')
  OR EXISTS (SELECT 1 FROM governance.region_entitlements e
             WHERE e.principal = CURRENT_ROLE() AND e.region = order_region);
ALTER TABLE analytics.orders ADD ROW ACCESS POLICY orders_region_policy ON (region);

CREATE OR REPLACE MASKING POLICY email_mask AS (val STRING) RETURNS STRING ->
  CASE WHEN IS_ROLE_IN_SESSION('PII_READER') THEN val
       ELSE REGEXP_REPLACE(val, '^[^@]+', '***') END;
ALTER TAG governance.tags.pii_email SET MASKING POLICY email_mask;
ALTER TABLE analytics.orders MODIFY COLUMN email SET TAG governance.tags.pii_email = 'email';
```

BigQuery row-level security, where principals without a matching policy see no rows:

```sql
CREATE ROW ACCESS POLICY emea_only
ON `proj.analytics.orders`
GRANT TO ('group:emea-analysts@example.com')
FILTER USING (region = 'EMEA');
```

Databricks Unity Catalog row filter and column mask:

```sql
CREATE FUNCTION region_filter(region STRING)
RETURN IF(is_account_group_member('global_finance'), true, region = 'EMEA');
ALTER TABLE analytics.orders SET ROW FILTER region_filter ON (region);

CREATE FUNCTION card_mask(card STRING)
RETURN CASE WHEN is_account_group_member('pii_readers') THEN card ELSE concat('************', right(card, 4)) END;
ALTER TABLE analytics.orders ALTER COLUMN card_number SET MASK card_mask;
```

The three engines differ in syntax but share the model: a boolean predicate per row and a value transformation per column, both evaluated per principal at query time.

### Example 3: auditing grants

An export of grants joined with last-use dates from access history (DuckDB v2.0.1; as of 2026-12-06):

```sql
CREATE TABLE grants AS SELECT * FROM (VALUES
  ('role',    'analyst_emea',     'SELECT', 'analytics.orders_secure', DATE '2026-01-10', NULL,              DATE '2026-12-01'),
  ('role',    'etl_orders',       'INSERT', 'analytics.orders',        DATE '2025-06-01', NULL,              DATE '2026-12-05'),
  ('role',    'etl_orders',       'SELECT', 'raw.payments',            DATE '2025-06-01', NULL,              DATE '2025-09-30'),
  ('user',    'jsmith',           'SELECT', 'analytics.orders',        DATE '2026-03-15', NULL,              DATE '2026-03-16'),
  ('role',    'contractor_q3',    'SELECT', 'analytics.customers',     DATE '2026-07-01', DATE '2026-09-30', DATE '2026-11-20'),
  ('role',    'bi_service',       'OWNERSHIP', 'analytics',            DATE '2024-02-01', NULL,              DATE '2026-12-06'),
  ('role',    'analyst_emea',     'SELECT', 'analytics.orders',        DATE '2026-05-02', NULL,              DATE '2026-12-02')
) t(grantee_type, grantee, privilege, object, granted_on, expires_on, last_used_on);

SELECT grantee, privilege, object,
       list_filter([
         CASE WHEN grantee_type = 'user' THEN 'direct grant to a user' END,
         CASE WHEN expires_on IS NOT NULL AND last_used_on > expires_on THEN 'used after expiry' END,
         CASE WHEN last_used_on < DATE '2026-12-06' - INTERVAL 90 DAY THEN 'unused for 90+ days' END,
         CASE WHEN privilege = 'OWNERSHIP' AND grantee LIKE '%service%' THEN 'service account owns a schema' END,
         CASE WHEN object = 'analytics.orders' AND grantee LIKE 'analyst%' THEN 'bypasses secure view' END
       ], lambda x: x IS NOT NULL) AS findings
FROM grants
WHERE len(findings) > 0
ORDER BY grantee, object;
```

| grantee | privilege | object | findings |
| :--- | :--- | :--- | :--- |
| analyst_emea | SELECT | analytics.orders | [bypasses secure view] |
| bi_service | OWNERSHIP | analytics | [service account owns a schema] |
| contractor_q3 | SELECT | analytics.customers | [used after expiry] |
| etl_orders | SELECT | raw.payments | [unused for 90+ days] |
| jsmith | SELECT | analytics.orders | [direct grant to a user, unused for 90+ days] |

The most serious finding is the first: `analyst_emea` can read the base table directly, so the secure view's row filter and masking protect nothing.
"Used after expiry" means the expiry was recorded but never enforced, which is why temporary access should be granted with an engine-enforced end date or a revocation job.
The pipeline's unused read on `raw.payments` is a least-privilege violation waiting to become an incident.

## Pitfalls

- Granting privileges directly to users, which makes access unreviewable and lets it survive job changes.
- Relying on secure views while some roles still hold select on the base table.
- Writing a policy per role instead of per rule, so every new role needs every policy edited.
- Hard-coding entitlements inside policy bodies instead of a mapping table, so every change is a code deploy.
- Depending on tag-based masking without measuring classification coverage; untagged columns are unprotected.
- Masking in the BI tool instead of the engine, leaving raw values in extracts and caches.
- Shared, long-lived service credentials used by several pipelines and by humans.
- Temporary access with a recorded expiry that nothing enforces.
- Forgetting that per-user row filters interact with caches, materialized views and extracts built by privileged roles.

## Interview questions

> [!question]- gov-access-roles-hierarchy | Why separate access roles from functional roles in a warehouse?
> Access roles bundle privileges on objects, functional roles represent jobs and inherit access roles.
> Onboarding is one role grant, and changing what a job can see is one inheritance change.
> Audits read one hierarchy instead of thousands of individual grants.

> [!question]- gov-access-tag-based | What problem does tag-based access control solve over plain RBAC?
> With RBAC, every new sensitive column needs grants or policies on every role.
> With tags, the policy is attached once to a classification such as pii.email and applies to every tagged column, including future ones.
> The new dependency is classification coverage, which becomes a security metric.

> [!question]- gov-access-rls-mapping | How do you design row-level security so that entitlement changes do not require code changes?
> The policy consults an entitlement mapping table of principal and allowed value.
> Granting or revoking a region is a governed row change, auditable and instant.
> Principals with no rows see nothing, which gives default deny.

> [!question]- gov-access-secure-view-bypass | Why can a secure view fail to protect data?
> It only governs queries that go through it.
> Any role with select on the base table bypasses its filters and masks.
> Native policies on the table, or strict ownership of the base table, close the gap.

> [!question]- gov-access-masking-hash | Is masking an email with an unkeyed SHA-256 hash safe?
> Not against a determined analyst: emails and phone numbers are guessable, so hashing candidates and matching reverses many values.
> BigQuery's own documentation warns that SHA-256 masking is open to brute force.
> Use a keyed hash or tokenization when joinability is needed, and nullify otherwise.

> [!question]- gov-access-pipeline-principal | How should a production pipeline authenticate and what should it be allowed to do?
> As its own service principal with short-lived credentials from workload identity or OAuth, stored and rotated by a secrets manager.
> It reads its source schemas and writes only its own target schemas, with no ownership of shared schemas and no grant rights.
> Humans never use its credentials.

> [!question]- gov-access-audit | What do you look for in a periodic access audit?
> Direct user grants, grants unused for a long time, expired temporary access still in use, privileged roles held by too many principals or service accounts, and paths that bypass protections.
> Combine the grant graph with access history and data classification.
> Owners recertify the roles on their assets.

> [!question]- gov-access-mask-where | Why mask in the engine rather than in the BI tool?
> Masking in the BI tool leaves raw values in query results, caches, extracts and any other client.
> Engine-side policies apply to every query from every tool.
> The BI layer can only add presentation, not security.

## Further reading

- Snowflake, [access control best practices](https://docs.snowflake.com/en/user-guide/security-access-control-considerations) - access roles and functional roles.
- Snowflake, [CREATE ROW ACCESS POLICY](https://docs.snowflake.com/en/sql-reference/sql/create-row-access-policy) and [tag-based masking policies](https://docs.snowflake.com/en/user-guide/tag-based-masking-policies).
- BigQuery, [row-level security](https://docs.cloud.google.com/bigquery/docs/managing-row-level-security) and [column data masking](https://docs.cloud.google.com/bigquery/docs/column-data-masking-intro).
- Databricks, [row filters and column masks](https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/manually-apply).
- NIST, SP 800-162, Guide to Attribute Based Access Control (ABAC) Definition and Considerations (2014).
- [Data Sharing and Multi-Tenancy](../06-Data-Architecture/13-Data-Sharing-and-Multi-Tenancy.md) - row-level isolation when the audience is another company.

## Related in the library

- [The-Distinguished-Engineer: Authorization Models, Scopes, RBAC, ABAC and Zanzibar ReBAC](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/15-API-Authorization-and-OWASP-Security/Authorization-Models-Scopes-RBAC-ABAC-and-Zanzibar-ReBAC.md) - the authorization models in depth.
- [The-Distinguished-Engineer: Tenant-Scoped Queries and PostgreSQL RLS](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/20-API-Engineering/15-API-Authorization-and-OWASP-Security/Defeating-BOLA-API1-2023-Tenant-Scoped-Queries-and-PostgreSQL-RLS.md) - row-level security for application tenancy.
- [The-Distinguished-Engineer: AWS IAM Policy Evaluation Engine](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_02_AWS_Deep_Dive/Chapter_01_IAM_Policy_Evaluation_Engine.md) - how cloud IAM decides allow and deny.
- [The-Distinguished-Engineer: GCP Cloud IAM Roles, Policies and Conditions](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_03_GCP_Deep_Dive/Chapter_02_Cloud_IAM_Roles_Policies_and_Conditions.md) - conditional IAM bindings.
- [The-Distinguished-Engineer: Constructing a Data Perimeter](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/17-Cloud-AI-Engineering/Volume_08_Security_Identity_and_the_Data_Perimeter/Chapter_06_Constructing_an_Impenetrable_Data_Perimeter.md) - network and identity perimeters around data stores.
- [The-Distinguished-Engineer: API Authentication and Authorization](https://github.com/shreejitverma/The-Distinguished-Engineer/blob/main/04-System-Design/04-APIs-and-Protocols/API-Authentication-and-Authorization.md) - OAuth, OIDC and JWT.
