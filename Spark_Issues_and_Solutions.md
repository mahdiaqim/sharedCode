# Common Apache Spark Issues & Solutions (Interview Guide)

---

## 1. 🔥 Data Skew (Most Common!)

**Problem:** One or few partitions have significantly more data than others, causing some tasks to take much longer while others finish quickly — bottlenecking the entire job.

**Causes:**
- Skewed keys (e.g., `null`, a popular user ID)
- Joins on non-uniform columns

**Solutions:**

| Technique | How |
|---|---|
| **Salting** | Add a random prefix to skewed keys, then join and remove prefix |
| **Broadcast Join** | Broadcast the smaller DataFrame to avoid shuffle |
| **Skew Join Hint** | `df.hint("skew", "col")` (Spark 3+) |
| **Repartition** | `df.repartition(n, col)` to redistribute data |
| **AQE (Adaptive Query Execution)** | Enable `spark.sql.adaptive.enabled=true` (auto-handles skew in Spark 3) |

```python
# Salting Example
from pyspark.sql.functions import concat, lit, floor, rand

df = df.withColumn("salted_key", concat("key", lit("_"), (rand() * 10).cast("int")))
```

---

## 2. 💾 Out of Memory (OOM) Errors

**Problem:** Executors or the driver crash due to insufficient memory.

**Types:**
- **Executor OOM** — too much data per partition
- **Driver OOM** — collecting too much data to driver (`collect()`, `toPandas()`)

**Solutions:**
```python
# Increase executor memory
spark.conf.set("spark.executor.memory", "8g")
spark.conf.set("spark.memory.fraction", "0.8")

# Avoid collect() on large datasets — use write() instead
df.write.parquet("output/path")  # ✅
df.collect()                     # ❌ on large data
```
- Increase partitions: `df.repartition(200)`
- Use `mapPartitions` instead of `map` for batch processing

---

## 3. 🔀 Shuffle Problems (Slow Joins & GroupBys)

**Problem:** Shuffling is the most expensive operation — it involves network I/O and disk writes.

**Solutions:**
```python
# 1. Broadcast small tables (< 10MB by default)
from pyspark.sql.functions import broadcast
df_large.join(broadcast(df_small), "id")

# 2. Tune shuffle partitions (default 200 is often wrong)
spark.conf.set("spark.sql.shuffle.partitions", "500")

# 3. Enable AQE to auto-tune
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
```

---

## 4. 😴 Small Files Problem

**Problem:** Reading/writing thousands of tiny files creates massive overhead on the driver and NameNode.

**Solutions:**
```python
# Coalesce before writing (reduces partitions without full shuffle)
df.coalesce(10).write.parquet("output/")

# Use repartition if data needs redistribution
df.repartition(10).write.parquet("output/")

# Enable file compaction (Delta Lake)
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
```

---

## 5. 🐢 DAG & Lazy Evaluation Misunderstanding

**Problem:** Developers call `count()` or `show()` repeatedly, triggering full recomputation each time.

**Solutions:**
```python
# Cache if reused multiple times
df.cache()     # Stores in memory
df.persist()   # Configurable storage level

# Unpersist when done
df.unpersist()

# Check the plan
df.explain(True)  # See physical/logical plan
```

---

## 6. 🔗 Cartesian Product / Exploding Joins

**Problem:** Joining without proper keys or using `crossJoin` creates O(N×M) rows, exploding data size.

**Solutions:**
- Always verify join keys are correct
- Add filters **before** the join, not after
- Use `semi join` when you only need existence check:

```python
df1.join(df2, "id", "left_semi")  # Only keeps rows from df1 that match df2
```

---

## 7. ⚠️ Serialization Issues

**Problem:** Using non-serializable objects (DB connections, custom classes) inside `map()` / `udf()`.

**Solutions:**
```python
# ❌ Wrong - connection created on driver
conn = get_db_connection()
df.map(lambda x: conn.query(x))

# ✅ Right - create connection inside each partition
def process_partition(iterator):
    conn = get_db_connection()  # Created on executor
    for row in iterator:
        yield conn.query(row)

df.rdd.mapPartitions(process_partition)
```

---

## 8. 📉 UDF Performance (User Defined Functions)

**Problem:** Python UDFs break Spark's JVM optimization — data serialized/deserialized between JVM and Python for every row.

**Solutions:**
```python
# ❌ Slow Python UDF
from pyspark.sql.functions import udf
@udf("double")
def slow_fn(x): return x * 2

# ✅ Use built-in Spark SQL functions (stay in JVM)
from pyspark.sql.functions import col
df.withColumn("result", col("value") * 2)

# ✅ If UDF is needed, use Pandas UDF (vectorized)
from pyspark.sql.functions import pandas_udf
import pandas as pd

@pandas_udf("double")
def fast_fn(s: pd.Series) -> pd.Series:
    return s * 2
```

---

## 9. ☁️ Driver Bottlenecks

**Problem:** The driver doing too much work — collecting data, running loops, or acting as a coordinator for too many tasks.

**Solutions:**
- Avoid `collect()`, `toPandas()` on large data
- Don't use driver as a computation node
- Use `foreach()` / `foreachPartition()` to push work to executors

---

## 10. 🗂️ Partition Misconfiguration

**Problem:** Too few partitions = underutilized cluster. Too many = task scheduling overhead.

**Rule of thumb:**
```
Ideal partitions = (Total Cores in Cluster) × 2 to 4
Partition size   = ~128MB to 256MB each
```

```python
# Check partition count
print(df.rdd.getNumPartitions())

# Repartition for parallelism (full shuffle)
df.repartition(200)

# Coalesce to reduce (no shuffle)
df.coalesce(50)
```

---

## 🎯 Quick Interview Cheat Sheet

| Issue | Key Solution |
|---|---|
| Data Skew | Salting + AQE + Broadcast join |
| OOM | Increase memory, reduce `collect()`, repartition |
| Slow Joins | Broadcast small tables, tune shuffle partitions |
| Small Files | `coalesce()` before write |
| Recomputation | `cache()` / `persist()` |
| Python UDF slow | Use built-ins or Pandas UDFs |
| Serialization | Create objects inside executors |
| Too many partitions | `coalesce()` / AQE |

---

## ⚙️ Most Important Configs to Know

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")           # AQE
spark.conf.set("spark.sql.shuffle.partitions", "200")          # Shuffle tuning
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10mb") # Broadcast threshold
spark.conf.set("spark.executor.memory", "8g")                  # Memory tuning
```
