# DBT Airbnb Bootcamp - Repository Analysis

## Executive Summary

This repository is a **Udemy course project** teaching data engineering with DBT (Data Build Tool) using Snowflake. It implements an Airbnb-like analytics pipeline with ~15 models, covering sources → dimensions → facts → marts.

---

## Project Structure

```
airbnb/                          # Main DBT project
├── dbt_project.yml             # Project config with hooks, grants, materialization defaults
├── _prod_profiles/             # Production Snowflake profiles
├── packages.yml                # dbt_utils, dbt_expectations
├── models/
│   ├── sources.yml             # 3 sources: listings, hosts, reviews
│   ├── schema.yml              # Tests, docs, contracts
│   ├── src/                    # 3 ephemeral source models
│   ├── dim/                    # 5 dimension models (tables/views)
│   ├── fct/                    # 1 fact model (incremental)
│   └── mart/                   # 1 mart model (microbatch)
├── macros/                     # 6 utility macros
├── snapshots/                  # 2 SCD Type 2 snapshots (unused)
├── seeds/                      # 1 CSV seed
├── tests/                      # Custom generic + singular tests
└── analyses/                   # 1 analysis file

dbt_dagster_project/             # Dagster orchestration layer
_course_resources/              # Course documentation (1574 lines)
```

---

## Data Model Lineage

```
RAW_LISTINGS ─────┬──► src_listings ──┬──► dim_listings_cleansed ──┬──► dim_listings_w_hosts
                  │                   └──► dim_long_term_listings
RAW_HOSTS ────────┴──► src_hosts ─────┬──► dim_hosts_cleansed (v1)
                  │                    └──► dim_hosts_cleansed_v2 (v2)
RAW_REVIEWS ──────┴──► src_reviews ───► fct_reviews ──────────────────────► mart_fullmoon_reviews
                                                                             ▲
seed_full_moon_dates ───────────────────────────────────────────────────────┘
```

---

## What's Done Well

### 1. Proper Data Modeling Layering
Clear separation: `src/` → `dim/` → `fct/` → `mart/`. Follows Kimball methodology with appropriate naming conventions.

### 2. Auditing Infrastructure
```yaml
on-run-start:
  - "CREATE TABLE IF NOT EXISTS {{ target.schema }}.audit_log ( model_name STRING, run_timestamp TIMESTAMP )"
post-hook:
  - "INSERT INTO {{ target.schema }}.audit_log VALUES ('{{ this }}', CURRENT_TIMESTAMP)"
```
Every model run is automatically logged.

### 3. Model Versioning
`dim_hosts_cleansed.sql` and `dim_hosts_cleansed_v2.sql` demonstrate versioning strategy with contracts:
```yaml
contracts:
  enforced: true
```

### 4. Incremental Strategy Diversity
- **Table** materialization for slowly-changing dims
- **View** for lightweight dims
- **Incremental** on fact tables with date filtering
- **Microbatch** on mart for near-real-time

### 5. Testing Coverage
| Type | Count | Examples |
|------|-------|----------|
| Schema tests | 12+ | unique, not_null, accepted_values, relationships |
| Generic tests | 2 | positive_values, minimum_row_count |
| Singular tests | 2 | dim_listings_minimum_nights, consistent_created_at |
| Unit tests | 1 | fullmoon_matcher |

### 6. Documentation
- Doc blocks in `docs.md`
- Overview in `overview.md`
- Column-level descriptions via `schema.yml`
- Source freshness defined

### 7. Security
- Key-pair auth for Snowflake (no password storage)
- Schema-level grants: `select: ["transform", "reporter"]`
- Environment variables for secrets

### 8. Dagster Integration
Proper orchestration layer separate from DBT project, demonstrating production deployment patterns.

---

## Issues and Anti-Patterns

### Critical

#### 1. `SELECT *` in Source Models
```sql
WITH raw_listings AS (
    SELECT * FROM {{ source('raw', 'listings') }}
)
```
**Problem:** Fragile to source schema changes. Hidden dependency on column order.

**Fix:** Explicit column list:
```sql
SELECT
    id,
    name,
    host_id,
    ...
```

#### 2. Disabled Python Models Left in Codebase
```python
dim_review_sentiment.py   # enabled=False
dim_fullmoon.py           # enabled=False
dim_review_sentiment.py   # enabled=False
```
**Problem:** Dead code, confusion for students, technical debt.

**Fix:** Either remove or document with `enabled` as environment variable.

#### 3. Snapshots Never Referenced
Two SCD Type 2 snapshots defined but no models use them:
- `raw_listings_snapshot.yml`
- `raw_hosts_snapshot.yml`

**Problem:** Wasted configuration, misleading.

**Fix:** Integrate or remove.

---

### Moderate

#### 4. Inconsistent Materialization Strategy
| Model | Materialization | Rationale |
|-------|-----------------|-----------|
| dim_listings_cleansed | View | ? |
| dim_hosts_cleansed | Table | Slowly changing |
| dim_listings_w_hosts | View | Joined dim |

No documented strategy for when to use table vs view.

#### 5. Hardcoded Values
```sql
NVL(host_name, 'N/A')  -- v2
```
**Problem:** 'N/A' hardcoded instead of using a macro or variable.

#### 6. Mart Model Tagged as Fact
```yaml
mart_fullmoon_reviews:
  tags: ['fact']
```
But it's in the `mart` folder and the project defaults `fct/` to `+tags: ['fact']`. Redundant.

#### 7. Source Tests on Raw Columns
```yaml
- name: room_type
  data_tests:
    - dbt_expectations.expect_column_distinct_count_to_equal:
        value: 4
```
Testing raw source data is good practice, but should be documented as **source integrity tests** vs **model contract tests**.

#### 8. Mixed Quality in dim_listings_w_hosts
Uses `SELECT *` in CTE from `dim_listings_cleansed`:
```sql
WITH listings AS (
    SELECT * FROM {{ ref('dim_listings_cleansed') }}
)
```
Should explicitly select only needed columns.

---

### Minor

#### 9. `.gitkeep` Files
Unnecessary `.gitkeep` files in `analyses/`, `macros/`, `snapshots/`, `seeds/` folders.

#### 10. Unit Test Data Type Mismatch Risk
`unit_tests.yml` expects `is_full_moon` as string `"not full moon"`. If the CASE statement changes, tests will silently pass with wrong logic.

#### 11. Example Profile with Placeholder Key
`_course_resources/EXAMPLE-profiles.yml` contains fake private key - could confuse beginners.

#### 12. Missing Intermediate Layer
Course mentions "intermediate models" but none exist. Complex transformations (like sentiment analysis) bypass intermediate staging.

---

## Metrics

| Metric | Value |
|--------|-------|
| Total Models | 15 |
| SQL Models | 12 |
| Python Models | 3 (2 disabled) |
| Macros | 6 |
| Tests (generic + singular) | ~18 |
| Packages | 2 (dbt_utils, dbt_expectations) |
| Snapshots | 2 (unused) |
| Seeds | 1 |
| Layers | 4 (src, dim, fct, mart) |

---

## Recommendations

### High Priority

1. **Replace all `SELECT *`** with explicit column lists in source models and CTEs
2. **Remove or enable disabled Python models**
3. **Remove unused snapshots** or document integration plan

### Medium Priority

4. **Create materialization strategy document** explaining table vs view decisions
5. **Extract hardcoded 'N/A'** to a macro or project variable
6. **Separate source tests** into `tests/source/` folder with clear naming
7. **Add intermediate/staging layer** for complex transformations

### Low Priority

8. Remove `.gitkeep` files
9. Add type annotations to Python models
10. Document expected source freshness thresholds
11. Add integration tests between layers

---

## Conclusion

This is a **solid educational repository** that covers major DBT features comprehensively. The data model follows industry standards (Kimball-style layering), and the project demonstrates production patterns like auditing, versioning, contracts, and incremental loading.

**Main weaknesses** are the `SELECT *` patterns, disabled dead code, and unused snapshots—all of which are common in course materials but propagate bad habits. The project would benefit from a cleanup pass before use in a production context.

**Score: 7/10** for educational value, **5/10** for production readiness.
