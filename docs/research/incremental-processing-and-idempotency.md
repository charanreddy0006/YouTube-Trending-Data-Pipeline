# Incremental Processing and Idempotency in the YouTube Trending Data Pipeline

**Repository:** YouTube Trending Data Pipeline  
**Research Area:** Bronze-to-Silver and Silver-to-Gold processing  
**Cloud Platform:** Amazon Web Services (AWS)  
**Status:** Technical research and architecture recommendation

---

## 1. Executive Summary

This research evaluates how to make the YouTube Trending Data Pipeline more efficient, reliable, and scalable by introducing incremental processing and idempotent data writes.

The pipeline follows a multi-layer data lake architecture:

- **Bronze:** Raw YouTube trending data stored in Amazon S3.
- **Silver:** Cleaned and transformed data generated using AWS Glue.
- **Gold:** Analytical datasets generated from Silver data.
- **Analytics:** Amazon Athena for querying processed datasets.

The existing implementation already contains useful building blocks, including AWS Glue DynamicFrames, source filtering, deduplication, Parquet output, and Step Functions retry configurations.

However, incremental source tracking, duplicate prevention, and safe destination writes are different problems and must be addressed independently.

### Final research conclusions

1. AWS Glue job bookmarks are suitable for tracking previously processed supported S3 source objects.
2. Bookmarks must be explicitly enabled in the Glue job configuration.
3. The existing business key should preserve separate observations across dates and regions.
4. Plain Parquet output requires a deliberate write strategy to handle retries and corrections.
5. Partition-level recomputation is the most practical first approach for the existing architecture.
6. Apache Iceberg is a strong long-term candidate when transactional updates and record-level merges are required.
7. Gold analytics should recompute affected aggregation scopes rather than blindly append repeated results.
8. Step Functions retries must be combined with idempotent processing logic.

No production code or AWS resources are changed as part of this research.

---

## 2. Existing Architecture

The current pipeline uses the following architecture:

```text
                YouTube Trending Dataset
                           |
                           v
                    Bronze Layer
                     Amazon S3
                           |
                           v
                  AWS Glue ETL Job
                 Bronze to Silver
                           |
                           v
                    Silver Layer
                  Parquet / S3
                           |
                           v
                  AWS Glue ETL Job
                 Silver to Gold
                           |
             +-------------+-------------+
             |             |             |
             v             v             v
          Trending      Channel       Category
          Analytics     Analytics     Analytics
             |             |             |
             +-------------+-------------+
                           |
                           v
                     Gold Layer
                      Amazon S3
                           |
                           v
                     Amazon Athena
                           |
                           v
                 Analytics and Reporting
```

### 2.1 Bronze Layer

The Bronze layer stores the source YouTube trending dataset in Amazon S3.

Its responsibility is to preserve raw input data for downstream transformations and possible reprocessing.

### 2.2 Silver Layer

The Bronze-to-Silver Glue job performs the following operations:

- Reads data from the AWS Glue Data Catalog.
- Uses a `push_down_predicate` to restrict source partitions.
- Processes the configured regions: `ca`, `gb`, `us`, and `in`.
- Applies deduplication using a Spark window function.
- Orders duplicate candidates using `_processed_at`.
- Writes Parquet output to the Silver S3 location.
- Partitions output by `region`.
- Calls `job.commit()` at the end of the Glue job.

The current logical deduplication key is:

```text
video_id + region + trending_date_parsed
```

### 2.3 Gold Layer

The Silver-to-Gold Glue job reads the cleaned Silver dataset and produces three analytical outputs:

1. Trending analytics.
2. Channel analytics.
3. Category analytics.

These outputs are stored in S3 and are intended for downstream analytical queries.

### 2.4 Orchestration

AWS Step Functions coordinates pipeline execution.

The state machine contains retry and error-handling configurations for processing tasks. This helps recover from certain failures, but retry configuration alone does not make an ETL operation idempotent.

---

## 3. Existing Implementation: Technical Assessment

| Component | Existing behavior | Assessment |
|---|---|---|
| Bronze source | S3 data accessed through Glue Catalog | Suitable for bookmark-based source tracking |
| Source filtering | `push_down_predicate` | Reduces unnecessary partition scanning |
| Deduplication | Spark window function | Useful within a processing execution |
| Deduplication key | Video, region, trending date | Preserves historical observations |
| Processing timestamp | `_processed_at` generated using current processing time | Not a reliable source-version timestamp |
| Silver output | Parquet through a Glue sink | Requires explicit retry-safe write semantics |
| Gold output | Aggregated analytical datasets | Requires a defined refresh strategy |
| Orchestration | Step Functions retries and catches | Supports recovery but does not guarantee exactly-once writes |

### Important implementation observations

**1. Deduplication is not automatically cross-run idempotency.**

A Spark window function can remove duplicates within the DataFrame being processed. It does not automatically prevent the same logical records from being written again during a later execution.

**2. Processing timestamps are not source timestamps.**

`current_timestamp()` represents when processing occurred. It should not be used as the sole indicator of which source record is newer.

**3. A Glue sink does not by itself establish the desired update semantics.**

The actual output behavior must be designed and verified. A repeated execution must not rely on assumptions about append, overwrite, or transactional behavior.

**4. Bookmark configuration cannot be confirmed from Python code alone.**

The presence of `job.init()`, `transformation_ctx`, and `job.commit()` is necessary for the relevant bookmark workflow, but the job's AWS configuration must also enable bookmarks.

---

## 4. AWS Glue Job Bookmarks: Research Findings

### 4.1 Purpose

AWS Glue job bookmarks maintain processing state between successful job executions.

They help a recurring ETL job identify previously processed source data and process new source data on subsequent runs.

For supported Amazon S3 sources, Glue uses object last-modified timestamps to determine which objects should be processed.

### 4.2 Required Components

A Glue script using bookmarks needs:

| Component | Purpose |
|---|---|
| `job.init()` | Initializes the Glue job and retrieves bookmark state |
| `transformation_ctx` | Identifies the source transformation and its bookmark state |
| Bookmark configuration | Enables bookmark functionality for the job |
| `job.commit()` | Persists bookmark state after successful processing |

Example:

```python
job.init(args["JOB_NAME"], args)

datasource = glueContext.create_dynamic_frame.from_catalog(
    database="youtube_database",
    table_name="bronze_statistics",
    transformation_ctx="datasource"
)

# Transform and write data.

job.commit()
```

The example illustrates the bookmark-related structure. The actual database and table names must match the repository's Glue Catalog configuration.

### 4.3 Bookmark Configuration

The relevant Glue job parameter is:

```text
--job-bookmark-option
```

Supported values include:

```text
job-bookmark-enable
job-bookmark-disable
job-bookmark-pause
```

For incremental processing, the intended configuration is:

```text
job-bookmark-enable
```

### 4.4 S3 Bookmark Behavior

For Amazon S3 input sources, Glue bookmarks track object modification information rather than individual rows.

This has several implications:

- Newly added source objects can be identified.
- Modified source objects can be processed again.
- Existing files are not treated as row-level change streams.
- A change to a file can cause that file to be processed again.
- A bookmark does not perform an upsert into the destination dataset.

Glue also uses `transformation_ctx` to associate bookmark state with a source transformation. Changing the source or transformation context can affect the previously stored bookmark state.

### 4.5 Concurrency Considerations

AWS documentation warns that multiple concurrent executions can interfere with S3 bookmark behavior.

For a bookmark-dependent Glue job, the recommended starting configuration is:

```text
Maximum concurrent runs = 1
```

Concurrency can be reconsidered after the processing design and bookmark behavior are validated.

### 4.6 Research Decision

**Recommendation: Use AWS Glue job bookmarks for source-level incremental tracking, provided the actual Glue job configuration is verified and the source is compatible.**

Bookmarks should not be treated as the destination deduplication mechanism.

---

## 5. Business Key and Deduplication Design

The existing logical business key is:

```text
(video_id, region, trending_date_parsed)
```

This is an appropriate candidate for identifying a particular video's trending observation in a specific region on a specific date.

### 5.1 Why All Three Fields Are Necessary

Consider the following example:

| video_id | region | trending_date |
|---|---|---|
| VIDEO_101 | IN | 2026-11-07 |
| VIDEO_101 | IN | 2026-11-08 |
| VIDEO_101 | US | 2026-11-08 |

These are three separate observations.

Deduplicating only on `video_id` would incorrectly remove historical or regional observations.

### 5.2 Recommended Duplicate Resolution

For records with the same business key:

1. Identify duplicate candidates.
2. Compare a trustworthy source update timestamp or source version, if available.
3. Retain the latest valid source version.
4. Apply a deterministic tie-breaker if timestamps are identical.
5. Preserve records from other dates and regions.

### 5.3 `_processed_at` Assessment

The current `_processed_at` field is generated during processing.

This means two executions can assign different processing timestamps to the same source record.

Therefore:

- It is useful for recording processing metadata.
- It does not necessarily indicate which source record is newer.
- It should not be the only field used to resolve corrected source records.

**Recommendation:** Preserve `_processed_at` as processing metadata and introduce a source-based ordering field only if the upstream dataset provides a trustworthy timestamp or version.

If the source does not provide one, define and document a deterministic tie-breaking rule.

---

## 6. Storage Strategy Evaluation

Three approaches were evaluated for maintaining Silver and Gold datasets.

### 6.1 Append-Only Parquet

New records are written as additional Parquet files.

**Advantages**

- Simple and compatible with the existing architecture.
- Preserves historical observations.
- Suitable for immutable snapshots and append-oriented datasets.

**Limitations**

- Repeated processing can introduce duplicate logical records.
- Correcting an existing record requires additional processing.
- Queries may need deduplication logic.

**Assessment:** Appropriate only when source records are immutable or when downstream deduplication is deliberately implemented.

### 6.2 Partition Overwrite

The pipeline identifies affected partitions and recomputes those partitions.

For example, a region/date partition can be rebuilt using all relevant records for that partition.

**Advantages**

- Compatible with the current Parquet-based architecture.
- Supports repeatable recomputation.
- Avoids rewriting unrelated partitions.
- Can make retries predictable when partition selection and writes are controlled.

**Limitations**

- Requires accurate identification of affected partitions.
- Incorrect partition selection can remove valid records.
- Concurrent writers require coordination.
- S3 file writes and Glue catalog metadata must be managed carefully.

**Assessment:** The most practical first approach for the existing architecture.

### 6.3 Apache Iceberg

Apache Iceberg is an open table format designed for analytical datasets.

It supports transactional table operations and record-level changes through operations such as:

```sql
MERGE INTO
UPDATE
DELETE
INSERT
```

**Advantages**

- Supports transactional table operations.
- Supports record-level updates and deletes.
- Provides snapshot-based table management.
- Supports schema and partition evolution.
- Works with supported AWS Glue and Athena integrations.

**Limitations**

- Requires table-format configuration.
- Requires compatible Glue, Spark, and Athena versions.
- Requires catalog and table-management decisions.
- Adds operational complexity compared with plain Parquet.

### 6.4 Comparison

| Capability | Append Parquet | Partition Overwrite | Apache Iceberg |
|---|---|---|---|
| Existing architecture compatibility | High | High | Requires configuration |
| Simple implementation | High | Medium | Lower |
| Duplicate prevention | Additional logic | Through controlled rewrite | Through merge logic |
| Record-level updates | Difficult | Partition-level recomputation | Supported |
| Historical snapshots | Preserved | Depends on overwritten partitions | Supported |
| Transactional table operations | No | No table-level transaction guarantee | Supported |
| Operational complexity | Low | Medium | Higher |

### 6.5 Final Storage Recommendation

For the current pipeline:

**Short-term:** Retain Parquet and implement controlled partition-level recomputation.

**Long-term:** Evaluate Apache Iceberg if the project requires record-level updates, transactional writes, concurrent writer management, and more advanced data lake table operations.

Iceberg should not be introduced solely to solve a problem that can be handled adequately through a simpler partition overwrite strategy.

---

## 7. Silver Layer: Recommended Processing Design

The recommended Bronze-to-Silver processing sequence is:

```text
Bronze S3 Source
      |
      v
Glue Job Bookmark
      |
      v
Read New or Modified Source Objects
      |
      v
Apply Schema and Data Cleaning
      |
      v
Deduplicate Using Business Key
      |
      v
Identify Affected Partitions
      |
      v
Recompute Affected Partitions
      |
      v
Write Silver Parquet Output
      |
      v
Validate Output
      |
      v
Commit Successful Glue Job
```

### Processing responsibilities

**Source tracking**

Use Glue bookmarks to identify new or modified source objects.

**Transformation**

Apply the existing data cleaning and transformation rules.

**Deduplication**

Use the logical key:

```text
(video_id, region, trending_date_parsed)
```

**Partition management**

Determine which Silver partitions are affected by the newly processed source records.

**Destination writing**

Rebuild the affected partitions using the complete relevant data for each partition, rather than blindly appending duplicate records.

**Validation**

Verify record counts, duplicate counts, schema, and partition correctness before considering the run successful.

### Important consideration

If a source file is modified and reprocessed, its corresponding destination partitions may need to be rebuilt using both the newly processed records and existing valid records for those partitions.

Rewriting a partition using only the newly arrived records could accidentally remove historical records already present in that partition.

---

## 8. Gold Layer: Incremental Aggregation Strategy

The Gold layer contains aggregated analytical outputs.

Repeatedly appending the same aggregate results can create duplicate analytical records or incorrect totals.

### 8.1 Recommended Approach

Use affected-partition recomputation as the initial strategy.

The processing sequence should be:

1. Identify changed Silver records.
2. Determine the affected dates and regions.
3. Identify which Gold aggregations depend on those records.
4. Read the required Silver data.
5. Recalculate affected analytical groups.
6. Replace the corresponding Gold output partitions.
7. Validate the resulting datasets.

### 8.2 Aggregation-Specific Considerations

| Gold dataset | Recommended refresh consideration |
|---|---|
| Trending analytics | Recompute affected date and region groups |
| Channel analytics | Recompute affected channel groups and any dependent date/region groups |
| Category analytics | Recompute affected category groups and their dependent scopes |

The exact refresh scope depends on the columns used in each aggregation.

For example, if channel analytics are calculated across the entire historical dataset, changing one historical record may affect a channel-level result beyond the current date.

The refresh strategy must therefore be derived from the actual `GROUP BY` columns and aggregation definitions, not assumed to be date-based.

### 8.3 Final Recommendation

Start with full recomputation of the affected analytical scope.

Introduce more complex incremental aggregation logic only after measuring the performance benefit and validating that the results match a full recomputation.

---

## 9. Idempotency and Failure Recovery

### 9.1 Definition

An operation is idempotent when repeating the same logical operation produces the same final state as performing it once.

For this pipeline, rerunning an ETL job must not create duplicate logical records or inconsistent analytical results.

### 9.2 Failure Scenario

Consider the following sequence:

1. Glue reads source objects.
2. Glue transforms the records.
3. Glue writes output to S3.
4. The job fails before successfully committing its bookmark state.
5. Step Functions retries the task.
6. The same source data may be processed again.

If output writing is append-only and no duplicate prevention exists, the retry can produce duplicate records.

### 9.3 Recommended Recovery Principles

- Use stable business keys.
- Use deterministic duplicate-resolution rules.
- Make destination writes repeatable.
- Recompute affected partitions when using Parquet.
- Use transactional table operations when using Iceberg.
- Avoid uncontrolled concurrent writers.
- Validate output before considering the processing operation complete.
- Keep source tracking and destination consistency as separate responsibilities.

### 9.4 Step Functions Retry Behavior

Step Functions supports retry and catch behavior for task failures.

A retry starts another task attempt according to the configured retry policy. It does not automatically reverse output written by a previous attempt.

Therefore, the Glue task must be safe to execute again.

**Recommendation:** Treat every retry as a potential repeated execution of the same logical processing operation.

---

## 10. Testing and Validation Design

The following tests define the expected behavior of the proposed architecture.

| Test | Input scenario | Expected result |
|---|---|---|
| 1 | First execution with new data | Correct Silver records are written |
| 2 | Same source input processed again | No duplicate logical records |
| 3 | Updated record with the same business key | Defined update rule is applied |
| 4 | New trending date | New historical observation is preserved |
| 5 | Same video in another region | Separate regional observation is preserved |
| 6 | Failure after destination write | Retry does not create inconsistent output |
| 7 | Gold job executed twice | Gold results remain consistent |
| 8 | One affected partition changes | Only the necessary processing scope is recomputed, where supported |
| 9 | Full refresh compared with incremental refresh | Both produce equivalent analytical results |

### 10.1 Validation Metrics

The following checks should be included:

**Data correctness**

- Total row count.
- Duplicate count using the business key.
- Null values in critical columns.
- Schema consistency.
- Valid region and date values.

**Partition correctness**

- Expected region partitions exist.
- Expected date partitions exist where applicable.
- Unaffected partitions remain unchanged.

**Gold consistency**

- Aggregated counts match the Silver source.
- Repeated executions produce equivalent results.
- Incremental results match a full recomputation for the same source state.

**Operational correctness**

- Bookmark state advances only after successful completion.
- Failed executions can be safely retried.
- Concurrent execution settings are appropriate.
- Processing logs identify the source objects and partitions handled.

These are proposed validation tests. They must not be reported as completed experiments until actually executed.

---

## 11. Final Target Architecture

```text
                 YouTube Trending Dataset
                            |
                            v
                       Bronze S3
                            |
                            v
                  AWS Glue Job Bookmarks
                    (Source Tracking)
                            |
                            v
                  Incremental Source Read
                            |
                            v
                   Data Transformation
                            |
                            v
                 Business-Key Deduplication
                            |
                            v
                  Identify Changed Partitions
                            |
                            v
                  Idempotent Silver Writes
                            |
                            v
                       Silver S3
                            |
                            v
                 Identify Affected Gold Scope
                            |
                            v
                 Recompute Gold Aggregations
                            |
                            v
                       Gold S3
                            |
                            v
                     Amazon Athena
                            |
                            v
                  Analytics and Reporting
```

This architecture separates three independent responsibilities:

| Responsibility | Mechanism |
|---|---|
| Source-level incremental tracking | AWS Glue job bookmarks |
| Record-level correctness | Business keys and deterministic deduplication |
| Destination-level idempotency | Partition recomputation or transactional table writes |

---

## 12. Final Technical Decisions

| Area | Final recommendation | Reason |
|---|---|---|
| Source tracking | AWS Glue bookmarks | Supported source-level incremental tracking |
| Bookmark configuration | Explicitly enable and verify | Script structure alone does not enable bookmarks |
| Job concurrency | Begin with one concurrent run | Avoid bookmark-related concurrency issues |
| Business key | `video_id + region + trending_date_parsed` | Preserves separate historical and regional observations |
| Timestamp handling | Keep processing time separate from source version | Avoid incorrect duplicate resolution |
| Silver format | Retain Parquet initially | Existing architecture compatibility |
| Silver write strategy | Controlled partition recomputation | Repeatable writes without introducing a new table format |
| Gold strategy | Recompute affected aggregation scopes | Avoid duplicate aggregate results |
| Long-term storage | Evaluate Apache Iceberg | Transactional record-level operations |
| Failure recovery | Retry-safe ETL operations | Step Functions retries can repeat processing |

---

## 13. Implementation Roadmap

The recommended implementation order is:

### Phase 1 — Configuration Verification

- Verify the actual Glue job bookmark setting.
- Verify maximum concurrent runs.
- Confirm source Catalog table and partition configuration.
- Confirm the Glue version and runtime.

### Phase 2 — Silver Processing

- Finalize the business key.
- Establish deterministic duplicate-resolution behavior.
- Identify affected partitions.
- Implement controlled partition recomputation.
- Validate repeated executions.

### Phase 3 — Gold Processing

- Document aggregation grouping columns.
- Determine affected Gold refresh scopes.
- Implement partition-level recomputation.
- Compare incremental output with full recomputation.

### Phase 4 — Reliability

- Test failure after output writing.
- Test retry behavior.
- Validate output consistency.
- Add operational logging and monitoring.

### Phase 5 — Long-Term Optimization

- Benchmark current Parquet processing.
- Evaluate Apache Iceberg compatibility.
- Compare operational complexity and cost.
- Adopt Iceberg only if its benefits justify migration.

---

## 14. Conclusion

The research indicates that the most appropriate immediate direction for the YouTube Trending Data Pipeline is to improve the existing Parquet-based architecture rather than immediately introducing a new table format.

AWS Glue bookmarks should handle supported source-level incremental tracking. Business-key deduplication should maintain record correctness. Controlled partition recomputation should provide repeatable destination writes. Gold processing should recalculate the affected analytical scopes.

Apache Iceberg remains a strong long-term option for transactional updates and record-level merges.

The central architectural principle is:

**Incremental source tracking, data deduplication, and idempotent destination writes must work together. None of these mechanisms independently guarantees a reliable incremental pipeline.**

This design provides a practical path toward a scalable, cost-conscious, and retry-safe data pipeline.

---

## 15. References

1. Amazon Web Services, "Using Job Bookmarks," AWS Glue Documentation.  
   https://docs.aws.amazon.com/glue/latest/dg/programming-etl-connect-bookmarks.html

2. Amazon Web Services, "Tracking Processed Data Using Job Bookmarks," AWS Glue Documentation.  
   https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html

3. Amazon Web Services, "Troubleshooting Glue Common Setup Errors," AWS Glue Documentation.  
   https://docs.aws.amazon.com/glue/latest/dg/glue-troubleshooting-errors.html

4. Amazon Web Services, "Using the Iceberg Framework in AWS Glue," AWS Glue Documentation.  
   https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html

5. Amazon Web Services, "MERGE INTO," Amazon Athena Documentation.  
   https://docs.aws.amazon.com/athena/latest/ug/merge-into-statement.html

6. Amazon Web Services, "Handling Errors in Step Functions Workflows," AWS Step Functions Documentation.  
   https://docs.aws.amazon.com/step-functions/latest/dg/concepts-error-handling.html

7. Apache Software Foundation, "Iceberg Spark Writes."  
   https://iceberg.apache.org/docs/latest/spark-writes/

---

## Research Completion Notes

**Completed in this document:**

- Existing architecture assessment.
- Glue bookmark behavior and configuration requirements.
- S3 bookmark limitations.
- Business-key assessment.
- Parquet append versus partition overwrite comparison.
- Apache Iceberg evaluation.
- Silver incremental processing design.
- Gold refresh strategy.
- Failure and retry analysis.
- Testing and validation design.
- Final architecture and implementation recommendations.

**Not claimed as completed:**

- Live AWS Console configuration verification.
- Production execution or failure-injection tests.
- Performance benchmarking.
- Cost benchmarking.
- Production implementation.

These require access to the actual AWS environment and controlled execution. The research conclusions above are the final technical recommendations based on the repository implementation and documented AWS behavior.