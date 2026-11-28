import scala.io.Source
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD

// ============================================================================
// TASK 1: Define Entity Class Named Student
// ============================================================================
case class Student(
    studentId: String,
    name: String,
    department: String,
    semester: Int,
    marks: Double
) extends Serializable {
  override def toString: String =
    f"$studentId%-8s | $name%-13s | $department%-28s | Sem $semester%d | $marks%6.2f"
}

object StudentPerformanceRDD {

  private val DepartmentMap = Map(
    "group A" -> "AI & Data Science",
    "group B" -> "Computer Science",
    "group C" -> "Electronics & Communication",
    "group D" -> "Mechanical Engineering",
    "group E" -> "Civil Engineering"
  )

  private val SemesterMap = Map(
    "some high school"   -> 1,
    "high school"        -> 2,
    "some college"       -> 3,
    "associate's degree" -> 4,
    "bachelor's degree"  -> 6,
    "master's degree"    -> 8
  )

  def loadStudents(csvPath: String): List[Student] = {
    val src = Source.fromFile(csvPath, "UTF-8")
    try {
      src.getLines().drop(1).filter(_.trim.nonEmpty).zipWithIndex.map { case (line, idx) =>
        val c = line.split(",").map(_.trim.stripPrefix("\"").stripSuffix("\""))
        val avg = math.rint(((c(5).toDouble + c(6).toDouble + c(7).toDouble) / 3.0) * 100.0) / 100.0
        Student(
          studentId  = f"STU${idx + 1}%04d",
          name       = f"Student_${idx + 1}%04d",
          department = DepartmentMap.getOrElse(c(1), "General Studies"),
          semester   = SemesterMap.getOrElse(c(2), 1),
          marks      = avg
        )
      }.toList
    } finally src.close()
  }

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf()
      .setAppName("Student Academic Performance Analysis Using Apache Spark RDDs")
      .setMaster("local[*]")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    try {
      // ======================================================================
      // TASK 1 & TASK 2: Create Student Objects & Convert Collection into RDD
      // ======================================================================
      println("\n=== TASK 1 & 2: Create Student Objects & Convert to RDD ===")
      val students: List[Student] = loadStudents("StudentsPerformance.csv")
      val studentRDD: RDD[Student] = sc.parallelize(students, numSlices = 4)
      println(s"Loaded ${students.size} students across ${studentRDD.getNumPartitions} partitions.")

      // ======================================================================
      // TASK 3: Core RDD Operations
      // ======================================================================
      println("\n=== TASK 3.1: Display All Student Records ===")
      studentRDD.collect().foreach(println)

      println("\n=== TASK 3.2: Students Scoring More Than 75 Marks ===")
      val highScorers = studentRDD.filter(_.marks > 75.0).collect()
      println(s"Count (> 75 marks): ${highScorers.length}")
      highScorers.foreach(println)

      println("\n=== TASK 3.3: Total Number of Students in Each Department ===")
      studentRDD.map(s => (s.department, 1)).reduceByKey(_ + _).sortByKey().collect()
        .foreach { case (dept, cnt) => println(f"  $dept%-30s : $cnt%d") }

      println("\n=== TASK 3.4: Average Marks of Students ===")
      val (sumMarks, totalCount) = studentRDD.map(s => (s.marks, 1))
        .reduce { case ((m1, c1), (m2, c2)) => (m1 + m2, c1 + c2) }
      println(f"  Average Marks = ${sumMarks / totalCount}%.2f")

      println("\n=== TASK 3.5: Student with Highest Marks ===")
      val topStudent = studentRDD.reduce((a, b) => if (a.marks >= b.marks) a else b)
      println(s"  Top Performer: $topStudent")

      // ======================================================================
      // TASK 4: Transformations (Lazy) vs. Actions (Eager)
      // ======================================================================
      println("\n=== TASK 4: RDD Transformations vs. Actions ===")
      val highDeptPairs = studentRDD.filter(_.marks > 75.0).map(s => (s.department, 1)) // Narrow
      val highDeptCount = highDeptPairs.reduceByKey(_ + _)                             // Wide (Shuffle)
      println("Transformations defined (filter, map, reduceByKey) -> no computation triggered yet.")
      println(s"Action count()   -> ${highDeptPairs.count()} high-scoring students")
      println(s"Action collect() -> ${highDeptCount.collect().mkString(", ")}")

      // ======================================================================
      // TASK 5: Observing Spark's Lazy Evaluation Behaviour
      // ======================================================================
      println("\n=== TASK 5: Lazy Evaluation Demonstration ===")
      val t0 = System.nanoTime()
      val lazyPipeline = studentRDD
        .filter { s => if (s.studentId == "STU0001") println("  [EXECUTOR] filter executed"); s.marks >= 70.0 }
        .map { s => if (s.studentId == "STU0001") println("  [EXECUTOR] map executed"); (s.department, s.marks) }
        .reduceByKey(math.max)
      println(f"Chained 3 transformations in ${(System.nanoTime() - t0) / 1e6}%.2f ms (ZERO executor logs above!).")
      println("Invoking action collect():")
      lazyPipeline.collect().sortBy(_._1).foreach { case (d, m) => println(f"  $d%-30s max = $m%.2f") }

      // ======================================================================
      // TASK 6: Examine the DAG Generated by Spark
      // ======================================================================
      println("\n=== TASK 6: Spark DAG & Lineage (toDebugString) ===")
      println(lazyPipeline.toDebugString)
      println(s"Spark Web UI: ${sc.uiWebUrl.getOrElse("http://localhost:4040")}")

      // ======================================================================
      // TASK 7: Cluster Task Distribution (Live Partition Inspection)
      // ======================================================================
      println("\n=== TASK 7: Partition & Cluster Task Distribution ===")
      studentRDD.mapPartitionsWithIndex { (pid, it) =>
        Iterator(s"  Partition $pid -> ${it.size} records (1 parallel task per partition)")
      }.collect().foreach(println)
    } finally {
      sc.stop()
    }
  }
}
