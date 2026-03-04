# ⚡ Distributed Single Scan on Spark (DSSS)

**Original Research:** Yassir Rochd & Imad Hafidi (2025)  
**Reproduction Study:** Hamdah Iqbal (L1F22BSDS0018), Asad Ali (L1F22BSDS0030)  
**Framework:** Apache Spark 3.5.4 (PySpark)

---

## 📌 Table of Contents

- [About the Project](#about-the-project)
- [Abstract](#abstract)
- [Algorithm Overview](#algorithm-overview)
- [Datasets](#datasets)
- [Environment Setup](#environment-setup)
- [Project Structure](#project-structure)
- [Results](#results)
- [Key Insights](#key-insights)
- [Limitations](#limitations)
- [Future Work](#future-work)
- [References](#references)

---

## 📖 About the Project

This repository integrates the **original DSSS research** with a **modern reproduction study**, validating the algorithm on Spark 3.5.4 using real-world datasets. DSSS adapts the Single Scan Frequent Itemset Mining (SSFIM) method to Spark's distributed, in-memory execution model — overcoming scalability and memory bottlenecks of classical algorithms like Apriori and FP-Growth.

---

## 📄 Abstract

Frequent Itemset Mining (FIM) is foundational to association rule discovery, recommendation systems, and knowledge extraction. Classical algorithms struggle in high-dimensional transactional environments. DSSS addresses this by:

- Performing **candidate generation and support counting in a single pass**
- Leveraging **Spark RDDs** to eliminate disk I/O overhead
- Reducing **network communication** via global hash table sharing
- Maintaining **complexity independent of dataset size** (dependent only on items per transaction)

Our reproduction achieved **50–70× speedup** over Spark's FP-Growth baseline, with robust scalability across 2–16 cores and resilience in dense transactional workloads.

---

## 🧠 Algorithm Overview

### Why Not Classical Algorithms?

| Algorithm | Limitation |
|---|---|
| **Apriori** | Multiple DB scans → high I/O, poor scalability |
| **FP-Growth** | Memory-intensive tree construction → bottlenecks in dense datasets |
| **SSFIM** | Efficient but sequential → impractical at scale |

### DSSS Key Design Principles

- **Single-scan candidate generation** — each transaction is processed exactly once
- **Global hash table** — itemset support values are incremented across transactions
- **RDD-based storage** — intermediate results stay in-memory, reducing disk I/O
- **Broadcast variables** (original) / **reduceByKey aggregation** (reproduction) — global sharing of itemset counts across executors

### Engineering Adaptations (Spark 3.x)

- **Replaced broadcast variables** with `mapPartitions` + `reduceByKey` — broadcast variables are immutable in Spark 3.x and unsuitable for updates
- **Restricted candidate generation to k ≤ 2** (singletons and pairs) to avoid combinatorial explosion in dense datasets like OTTO
- **Validated correctness** against FP-Growth outputs and SQL aggregation baselines

---

## 📁 Datasets

Two real-world datasets were discretized into transactional format using **quantile-based binning (10 bins)**:

| Dataset | Rows | Features | Avg Transaction Length | Max Length | Encoding |
|---|---|---|---|---|---|
| **HIGGS** | 100,000 | 29 | 28 | 28 | Quantile bins = 10 |
| **OTTO** | 61,878 | 93 | 93 | 93 | Quantile bins = 10 |

- **HIGGS** — continuous scientific features discretized via `approxQuantile`, encoded as string labels (e.g., `f0_q3`)
- **OTTO** — dense e-commerce product features, producing transactions of average length 93
- **Output format** — Snappy-compressed Parquet files for efficient Spark ingestion

---

## 🛠️ Environment Setup

### Requirements

- Python 3.12.3 (virtual environment)
- Apache Spark 3.5.4 (PySpark)
- OpenJDK 17.0.17
- Ubuntu 24.04 LTS (WSL2)

### Dependencies

```bash
pip install numpy pandas matplotlib pyarrow pyspark
```

### Hardware Used

- 16 logical cores
- 32 GB RAM
- SSD storage
- Single-node Spark with executor cores varied at: **2, 4, 8, 16**

---

## 📂 Project Structure

```
📦 dsss-spark
 ┣ 📂 data/
 ┃ ┣ 📄 dataset_stats_higgs.txt
 ┃ ┗ 📄 dataset_stats_otto.txt
 ┣ 📂 results/
 ┃ ┗ 📄 *.csv                         # Runtime and itemset outputs
 ┣ 📂 plots/
 ┃ ┗ 🖼️ *.png                         # Generated visualizations
 ┣ 📂 scripts/
 ┃ ┣ 📄 prepare_transactions_higgs_subset.py
 ┃ ┣ 📄 prepare_transactions_otto.py
 ┃ ┣ 📄 run_dsss_higgs_k2.py
 ┃ ┣ 📄 run_dsss_higgs_k2_savecsv.py
 ┃ ┣ 📄 run_dsss_otto_full.py
 ┃ ┣ 📄 run_dsss_otto_full_savecsv.py
 ┃ ┣ 📄 run_fpgrowth_k2_sweep.py      # FP-Growth baseline
 ┃ ┣ 📄 exact_pairs_baseline.py       # Ground truth validation
 ┃ ┣ 📄 run_scaling_higgs_localcores.py
 ┃ ┗ 📄 make_plots.py
 ┣ 📄 README.md
 ┗ 📄 report.docx
```

---

## 📊 Results

### Runtime: DSSS vs FP-Growth (HIGGS, k ≤ 2)

| minSup | DSSS (sec) | FP-Growth (sec) | Speedup |
|---|---|---|---|
| 0.001 | 3.21 | 173.49 | **54×** |
| 0.002 | 1.88 | 143.08 | **76×** |
| 0.003 | 1.83 | 137.13 | **75×** |
| 0.004 | 1.82 | 134.81 | **74×** |
| 0.005 | 1.81 | 133.62 | **74×** |

### Scalability (HIGGS, minSup = 0.005)

| Cores | Runtime (sec) |
|---|---|
| 2 | 6.32 |
| 4 | 3.84 |
| 8 | 2.97 |
| 16 | 2.84 |

### Runtime Stability (OTTO, k ≤ 2)

| minSup | DSSS (sec) | Frequent Itemsets |
|---|---|---|
| 0.001 | 15.44 | 48,199 |
| 0.002 | 15.50 | 47,467 |
| 0.003 | 14.90 | 46,113 |
| 0.004 | 14.88 | 44,464 |
| 0.005 | 15.08 | 42,644 |

---

## 💡 Key Insights

### ⚡ DSSS vs FP-Growth
- FP-Growth constructs a recursive FP-Tree that grows exponentially in dense datasets → high memory and long runtimes
- DSSS avoids tree construction entirely, using a single pass with lightweight hash-table counting
- Achieved **50–70× speedup** on HIGGS, directly attributable to the one-pass design

### 📈 Scalability
- Runtime decreased significantly from 2 → 16 cores, demonstrating effective Spark parallelism
- Minor flattening at higher core counts due to Spark task scheduling and shuffle overhead — inherent to distributed frameworks, not algorithmic inefficiency

### 🏋️ Dense Dataset Resilience
- OTTO (avg length 93) is prone to combinatorial explosion — FP-Growth regularly failed with heap OOM errors
- DSSS maintained stable runtimes (~12–15 sec) across all support thresholds, bound by pairs per transaction rather than dataset size

### ✅ Correctness
- DSSS itemset counts matched FP-Growth outputs exactly for singletons and pairs
- Top frequent itemsets confirmed: `('f20_q0',)` support 65,027 in HIGGS; `('feat_6_q0',)` support 60,710 in OTTO

---

## ⚠️ Limitations

- **k ≤ 2 restriction** — higher-order itemsets (triplets+) not explored due to combinatorial explosion risk
- **Single-node execution** — cluster-level overheads (network latency, shuffle costs, executor imbalance) not captured
- **FP-Growth baseline instability** — heap OOM errors at low support thresholds limited direct comparisons
- **Dataset scope** — only two datasets evaluated; broader domain generalization (retail, healthcare, IoT) not performed
- **Hardware constraints** — results reflect a 16-core/32 GB RAM local environment, not industrial-scale infrastructure

---

## 🔭 Future Work

- **Higher-order itemsets** — extend beyond k ≤ 2 using pruning or approximate counting strategies
- **Cluster-scale evaluation** — deploy on multi-node Spark to capture distributed overheads
- **Streaming adaptation** — integrate with Spark Structured Streaming for real-time FIM under sliding windows
- **Hybrid approaches** — combine DSSS's single-scan efficiency with tree-based compression for balance between memory and completeness
- **Broader validation** — test across retail, healthcare, cybersecurity, and IoT sensor datasets
- **Engineering enhancements** — checkpointing, fault tolerance, GPU acceleration, and Docker reproducibility packages

---

## 📚 References

- Rochd, Y., & Hafidi, I. (2025). *Distributed Single Scan on Spark (DSSS)*. Original Research.
- Han, J., Pei, J., & Yin, Y. (2000). Mining frequent patterns without candidate generation. *ACM SIGMOD*.
- Apache Spark MLlib — FP-Growth: https://spark.apache.org/docs/latest/ml-frequent-pattern-mining.html

---

## 📬 Contact

**Asad Ali**   
**Hamdah Iqbal**  
Feel free to open an issue for questions about the implementation or results.
