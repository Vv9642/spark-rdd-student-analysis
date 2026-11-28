# Assignment 1: Student Academic Performance Analysis Using Apache Spark RDDs

Clean, flat **Scala + Apache Spark RDD** project solving Tasks 1–7 strictly in order.

## Dataset
- **File:** `StudentsPerformance.csv` (100 real student records, compatible 1:1 with the full 1,000-row dataset)
- **Kaggle Source:** https://www.kaggle.com/datasets/spscientist/students-performance-in-exams
- **GitHub Mirror:** https://github.com/rashida048/Datasets/blob/master/StudentsPerformance.csv

## Files (Flat Structure)
- `StudentPerformanceRDD.scala` — Complete Scala Spark RDD code sorted sequentially from Task 1 to Task 7
- `build.sbt` — Scala 2.12.18 + Spark Core 3.5.1 config (with Java 17 JVM options)
- `StudentsPerformance.csv` — Dataset file

## How to Run
```bash
sbt run
```

## Verified Results (on `StudentsPerformance.csv`)
- **Total Students:** 100
- **Students Scoring > 75 Marks:** 20
- **Average Marks:** 62.82
- **Top Scorer:** `STU0003` (Computer Science, Semester 8, **92.67** marks)

## Task 7: How Spark Distributes Processing Tasks Across a Cluster
1. **Driver & SparkContext** convert RDD transformations into a logical DAG.
2. **Cluster Manager (YARN / Kubernetes / Standalone)** allocates CPU cores and RAM and launches Executor JVMs on Worker Nodes.
3. **DAGScheduler** splits the DAG at wide-dependency (shuffle) boundaries (`reduceByKey`) into Stages (`ShuffleMapStage` -> `ResultStage`).
4. **TaskScheduler** launches 1 parallel Task per RDD partition per stage onto Executors using data locality.
5. **Fault Tolerance:** Immutable RDD lineage automatically recomputes any lost partition if an Executor crashes.
