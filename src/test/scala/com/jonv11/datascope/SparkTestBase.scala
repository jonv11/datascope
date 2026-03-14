package com.jonv11.datascope

import org.apache.spark.sql.SparkSession
import org.scalatest.{BeforeAndAfterAll, Suite}

/** Shared trait for Spark integration tests.
  *
  * Creates a single local SparkSession before all tests in a suite and stops it afterwards.
  * All tests in a suite share the same session (avoids repeated start/stop overhead).
  *
  * Mix into any ScalaTest suite that needs a SparkSession:
  * {{{
  * class MySpec extends FlatSpec with Matchers with SparkTestBase { ... }
  * }}}
  */
trait SparkTestBase extends BeforeAndAfterAll { self: Suite =>

  /** The shared SparkSession. Available to all tests in the suite after `beforeAll`. */
  @transient var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession
      .builder()
      .master("local[2]")
      .appName(getClass.getSimpleName)
      .config("spark.ui.enabled", "false")
      // Reduce shuffle partitions so that tests complete quickly
      .config("spark.sql.shuffle.partitions", "2")
      // Suppress noisy Spark info logs in test output
      .config("spark.driver.extraJavaOptions", "-Dlog4j.rootCategory=WARN,console")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) {
        spark.stop()
        spark = null
      }
    } finally {
      super.afterAll()
    }
  }
}
