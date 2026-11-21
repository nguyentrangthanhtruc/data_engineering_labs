# L06 — My results

Machine: Dell Vostro 15-3568 (Intel Core i3 / WSL2 Docker, 4 cores)   Spark: 4.1.3 local[4]   Date: 2026-11-21

**E4 repartition vs coalesce**
`repartition(64)` (`48.63 s`, 68 tasks) and `repartition(4)` (`22.07 s`, 8 tasks) trigger a full shuffle (`Exchange`) to redistribute rows evenly into exact file counts, whereas `coalesce(4)` (`13.13 s`) and `coalesce(1)` (`14.32 s`) avoid shuffling (`Coalesce`) by merging existing partitions locally. Here, `coalesce(4)` produces only **3 files** because `coalesce` can only reduce—never increase—partition count, and the input Parquet dataset starts with 3 partitions. Although `coalesce(1)` avoids a shuffle, it is dangerous on big data because it forces all data onto a single task/core (13,828 ms here, risking Out-Of-Memory crashes and disk spills at scale) and pushes `parallelism=1` upstream into preceding narrow stages.

**E5 cache**
Without caching, running three aggregations on `cleaned` takes `42.73 s` (~14.2 s each) because Spark re-reads the Parquet input and re-executes the expensive `dropDuplicates` shuffle three separate times. Persisting with `MEMORY_AND_DISK` pays the materialisation cost once via `count()` (`15.1 s`, storing ~62.2 MB / 2,869,714 rows in memory with zero disk spill), allowing all three subsequent aggregations to finish in just `6.52 s` (`21.62 s` total—cutting overall runtime in half).


Paste the table printed at the end of `spark-submit /lab/src/l06_experiments.py` (also in
`results/results.csv`). Run the script **twice** and use the second run.

| experiment | variant | seconds | total tasks | task median ms | task max ms | plan (final) | note |
|---|---|---|---|---|---|---|---|
| E1 | AQE off, shuffle.partitions=200 | 6.07 | 204 | 25.0 | 125.0 | Exchange |  |
| E1 | AQE off, shuffle.partitions=8 | 1.35 | 12 | 971.0 | 998.0 | Exchange |  |
| E1 | AQE off, shuffle.partitions=1 | 0.96 | 5 | 532.0 | 644.0 | Exchange |  |
| E1 | AQE on,  shuffle.partitions=200 | 0.89 | 5 | 515.0 | 527.0 | AQEShuffleRead Exchange |  |
| E2 | AQE off, broadcast (threshold 10MB) | 2.51 | 13 | 1530.0 | 1544.0 | BroadcastExchange BroadcastHashJoin Exchange |  |
| E2 | AQE off, sort-merge (threshold -1) | 3.43 | 21 | 715.0 | 1345.0 | Exchange SortMergeJoin |  |
| E2 | AQE on,  threshold -1 + broadcast() hint | 1.01 | 6 | 423.0 | 483.0 | AQEShuffleRead BroadcastExchange BroadcastHashJoin Exchange |  |
| E3 | skewed SMJ, AQE off | 9.9 | 40 | 437.0 | 5332.0 | Exchange SortMergeJoin |  |
| E3 | salted SMJ (salt=64), AQE off | 15.74 | 56 | 2021.0 | 5149.0 | Exchange SortMergeJoin |  |
| E3 | skewed SMJ, AQE skewJoin on | 6.25 | 43 | 431.0 | 1802.0 | AQEShuffleRead Exchange SortMergeJoin(skew=true) | look for AQEShuffleRead (skewed) in the SQL tab |
| E4 | repartition(64) | 25.08 | 68 | 874.0 | 2416.0 | Exchange | 64 files |
| E4 | repartition(4) | 9.48 | 8 | 4456.0 | 4743.0 | Exchange | 4 files |
| E4 | coalesce(4) | 6.09 | 4 | 5464.0 | 5485.0 | Coalesce | 3 files |
| E4 | coalesce(1) | 9.34 | 1 | 9186.0 | 9186.0 | Coalesce | 1 files |
| E5 | no cache | 12.83 |  |  |  |  | 3 aggregations |
| E5 | cache materialisation (count) | 10.9 |  |  |  |  | 2869714 rows |
| E5 | with cache (MEMORY_AND_DISK) | 3.51 |  |  |  |  | 3 aggregations |


## Observations (2–4 sentences each)

**E1 shuffle partitions / AQE coalescing**
With AQE disabled, `shuffle.partitions=200` spawns 204 tasks for a small dataset, creating heavy task-scheduling overhead (`6.07 s` despite `25.0 ms` median task time). Hand-tuning down to 8 partitions drops runtime to `1.35 s`, and 1 partition runs in `0.96 s` by eliminating multi-task overhead. Turning AQE on with `partitions=200` triggers `AQEShuffleRead`, automatically coalescing tiny post-shuffle partitions down to 5 tasks and finishing fastest at `0.89 s` without manual tuning.

**E2 broadcast vs sort-merge**
Disabling broadcast (`threshold -1`) forces a `SortMergeJoin` (`3.43 s`, 21 tasks), requiring an expensive full shuffle (`Exchange`) on both the large `trips` fact table and the tiny `zones` lookup table. Enabling broadcast switches the plan to `BroadcastHashJoin` (`2.51 s`), eliminating the fact-table shuffle. Combining `AQE on` with the explicit `F.broadcast()` hint further coalesces post-join partitions down to 6 tasks and cuts runtime to `1.01 s`.

**E3 skew: baseline vs salting vs AQE**
In the skewed `SortMergeJoin` baseline (`9.9 s`), `key=0` (~60% of rows) creates a severe straggler task (`max=5332.0 ms` vs `median=437.0 ms`). On this small local 4-core setup, manual salting (`salt=64`) actually increases total runtime to `15.74 s` because the overhead of generating random salts, replicating the hot dimension key 64 times, and shuffling a composite `(key, salt)` outweighs the skew savings. By contrast, enabling `AQE skewJoin` dynamically detects and splits the skewed partition at runtime (`SortMergeJoin(skew=true)`), cutting max task time to `1802.0 ms` and total runtime to `6.25 s` with zero query changes.

**E4 repartition vs coalesce**
`repartition(64)` (`25.08 s`, 68 tasks) and `repartition(4)` (`9.48 s`, 8 tasks) perform a full shuffle (`Exchange`) to redistribute data evenly into exact file counts, whereas `coalesce(4)` (`6.09 s`) and `coalesce(1)` (`9.34 s`) avoid shuffling (`Coalesce`) by merging existing partitions locally. Here, `coalesce(4)` produces only **3 files** because `coalesce` can only reduce—never increase—partition count, and the input Parquet dataset starts with 3 partitions. Although `coalesce(1)` avoids a shuffle, it is dangerous on big data because it forces all data onto a single task/core (`9186.0 ms` here, risking Out-Of-Memory crashes and disk spills at scale) and pushes `parallelism=1` upstream into preceding narrow stages.

**E5 cache**
Without caching, running three aggregations on `cleaned` takes `12.83 s` because Spark re-reads the Parquet input and re-executes the expensive `dropDuplicates` shuffle three times. Persisting with `MEMORY_AND_DISK` pays the materialisation cost once via `count()` (`10.9 s`, storing ~62.2 MB / 2,869,714 rows in RAM with zero disk spill), allowing all three subsequent aggregations to finish in just `3.51 s` (~3.6x faster query execution, with even greater net savings as more downstream actions reuse the cached DataFrame).

## Recommendations for a production job on a 20-node cluster
- **Keep AQE enabled by default:** Enable `spark.sql.adaptive.enabled=true` along with `coalescePartitions` and `skewJoin` so Spark dynamically merges small post-shuffle partitions and splits skewed keys at runtime without fragile manual tuning.
- **Size initial shuffle partitions to cluster cores:** Set `spark.sql.shuffle.partitions` to roughly **2x–3x the total number of cluster CPU cores** (e.g., 640–1,000 partitions on a 20-node × 16-core cluster) to target ~128–200 MB per partition, letting AQE coalesce down when data shrinks after filtering.
- **Prefer Broadcast Joins for small dimension tables:** Broadcast lookup tables under ~50–100 MB (depending on driver and executor memory) via `autoBroadcastJoinThreshold` or `F.broadcast()` to avoid shuffling massive fact tables; reserve manual salting for extreme skew patterns that AQE cannot split cleanly.
- **Write output safely and cache selectively:** Never use `coalesce(1)` on large production datasets—use `repartition(N)` or `coalesce(N)` sized to ~128 MB–1 GB per Parquet file to balance parallelism and avoid the small-file problem. Only `persist(MEMORY_AND_DISK)` DataFrames that are reused across multiple actions after expensive shuffles, and call `unpersist()` once done.


## CHECKPOINT QUESTIONS
1. Our dataset is tiny (~50 MB), so 200 partitions spawns 200 small tasks where scheduling overhead takes longer than the actual work (6.07 s total vs 25 ms median). On real big data, partitions=1 forces everything onto one core, causing disk spills and Out-Of-Memory (OOM) crashes.

2. AQEShuffleRead merges adjacent tiny post-shuffle partitions into fewer, larger ones before the next stage starts. Unlike the static planner, AQE uses actual runtime shuffle statistics (exact partition byte sizes and row counts) from the finished shuffle stage.

3. The huge gap between task median ms (437 ms) and task max ms (5332 ms) proves skew. On 4 cores with small data, salting adds extra work (generating salts, exploding the lookup side 64x, shuffling a wider key) that outweighs the time saved. It wins clearly on large multi-node clusters where one hot key causes OOMs or leaves dozens of cores idle.

4. AQE flags a partition as skewed if it is larger than both 5x the median partition size and 256 MB, then splits it into smaller chunks and duplicates the matching join partition. Unlike salting, AQE only fixes skew in joins (not groupBy) and still has to run the initial shuffle first.

5. Avoid broadcasting when executor or driver memory is tight (a compressed Parquet file expands much larger in JVM heap and can cause OOMs), or when the small table is on the preserved side of a LEFT or FULL OUTER JOIN.

6. repartition(n) shuffles, while coalesce(n) avoids shuffling by merging local partitions. coalesce(n) can create unbalanced files and also drops the previous narrow stage's parallelism down to n.

7. Caching cleaned avoided re-running an expensive dropDuplicates shuffle three times (12.83 s down to 3.51 s). Caching a plain Parquet scan rarely helps because reading Parquet from OS cache is already fast, while caching wastes JVM heap and adds GC overhead.

8. Tuning checklist:
- Filter and select needed columns early before shuffling.
- Keep AQE on and set shuffle.partitions to ~2-3x total cluster cores.
- Broadcast small lookup tables and fix data skew (AQE or salting).
- Cache (MEMORY_AND_DISK) only DataFrames reused after heavy shuffles, then unpersist().
- Size output partitions (~128-256 MB/file) and avoid coalesce(1).
