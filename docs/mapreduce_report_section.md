# Hadoop MapReduce Implementation (Hadoop Streaming with Python)

*Report section: Phase 3, MapReduce part. NYC 311 Pulse, 2025 service requests.*

## 1. Task Definition

The analytical task used for the MapReduce implementation is: **count the number of 311 service requests per `complaint_type` across the full 2025 dataset** (3,655,759 records). The same task is used for the PySpark and Pandas implementations so that correctness and execution time can be compared fairly.

## 2. Input Data and Storage

The cleaned Parquet dataset produced in Phase 2 (12 monthly partitions) was exported to CSV, keeping seven columns: `unique_key`, `created_date`, `closed_date`, `agency`, `complaint_type`, `borough`, `status`. Hadoop Streaming with Python reads text, so Parquet could not be used directly. The 12 CSV files (about 320 MB in total, no header row) were uploaded to HDFS at `/nyc311/clean_csv/`. The job reads the whole folder, so all 12 months are processed in a single job.

## 3. Implementation

**Mapper (`mapper.py`).** Reads each CSV line from standard input, takes `complaint_type` (column index 4) and emits `complaint_type<TAB>1`. Rows with an empty complaint type are skipped. Of the 3,655,759 input records, 3,655,717 were emitted and 42 were skipped.

**Reducer (`reducer.py`).** Receives the mapper output sorted by key and sums the values for each complaint type, emitting `complaint_type<TAB>total`.

**Combiner.** The reducer is reused as a combiner. This is valid because summation is associative and commutative, so partial sums computed on each mapper's output do not change the final result.

**Execution.** The job was executed with the Hadoop Streaming jar (`hadoop-streaming-3.2.4.jar`) on Hadoop 3.2.4, reading from and writing to HDFS. Terminal logs for every run are included in the submission (`job_no_combiner.log`, `job_with_combiner.log`, `scale_1.log`, `scale_3.log`, `scale_6.log`).

## 4. Correctness

The output of the job without a combiner and the output of the job with a combiner were compared with `fc.exe` and are **identical** (no differences). The top results also match the totals verified earlier in the Phase 2 cleaned dataset:

| Complaint type | Count |
| --- | --- |
| Illegal Parking | 577,257 |
| Noise - Residential | 463,349 |
| HEAT/HOT WATER | 315,948 |
| Noise - Street/Sidewalk | 173,049 |
| Blocked Driveway | 172,723 |

Note: the dataset stores some categories in more than one letter case (for example `PLUMBING` with 69,557 and `Plumbing` with 3,111). They are kept as separate keys, exactly as they appear in the data.

## 5. Effect of the Combiner

Counters were taken from the job logs for the full 12-month run.

| Metric | Without combiner | With combiner |
| --- | --- | --- |
| Map output records | 3,655,717 | 3,655,717 |
| Reduce input records | 3,655,717 | 2,063 |
| Map output materialized bytes | 76,747,439 (about 73 MB) | 49,113 (about 48 KB) |
| Spilled records | 7,311,434 | 4,126 |
| Execution time | 21.6 s | 22.7 s |

The combiner reduced the number of records sent to the reducer by about 99.94 percent (from 3.66 million to 2,063), and reduced the shuffled data from about 73 MB to about 48 KB. Execution time did not improve; it was about one second slower. The job ran in Hadoop's local mode on a single machine, where there is no network transfer to save, and the combiner adds an extra Python process per mapper. The benefit of the combiner is therefore expected to appear mainly on a real cluster, where shuffle traffic crosses the network. This explanation is an interpretation of the results and was not tested on a cluster.

## 6. Scalability

The job (with combiner) was run on 1, 3, 6 and 12 monthly files.

| Months | Input records | Execution time |
| --- | --- | --- |
| 1 | 336,697 | 4 s |
| 3 | 973,803 | 8 s |
| 6 | 1,858,748 | 13 s |
| 12 | 3,655,759 | 22.7 s |

Execution time grows roughly linearly with input size: doubling the data roughly doubles the time. Part of the time is fixed startup cost, so small inputs are relatively slower per record.

## 7. Limitations

- The jobs ran in Hadoop **local mode** (`mapreduce.framework.name=local`) because YARN was not configured on the machine. HDFS was used for input and output, but tasks were executed sequentially on one machine, so this does not demonstrate true distributed speedup.
- Each configuration was run once. Times are taken from log timestamps and rounded to the second, so small differences (such as the one second between the combiner and no-combiner runs) are within measurement noise.
- A large share of the runtime is the start of a Python process for each task, not the computation itself.
- The cleaned data was exported from Parquet to CSV with seven columns, which is an extra preprocessing step required by Hadoop Streaming.
