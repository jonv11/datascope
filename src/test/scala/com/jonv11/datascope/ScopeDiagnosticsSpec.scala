package com.jonv11.datascope

import com.jonv11.datascope.cleanup.{Allow, Retain}
import com.jonv11.datascope.config.ScopeConfig
import com.jonv11.datascope.core._
import org.junit.runner.RunWith
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.junit.JUnitRunner

@RunWith(classOf[JUnitRunner])
class ScopeDiagnosticsSpec extends AnyFlatSpec with Matchers with SparkTestBase {

  "ScopeDiagnostics" should "return one entry per registered dataset" in {
    var capturedDiag: List[_] = Nil
    PersistenceScope.use("diag-test") { scope =>
      val df = spark.range(10).toDF()
      scope.manage(df, name = "df1")
      scope.manage(df, name = "df2")
      capturedDiag = scope.diagnostics
    }
    capturedDiag should have size 2
  }

  it should "include correct name, policy, and ownership in diagnostics" in {
    PersistenceScope.use("diag-fields") { scope =>
      val df       = spark.range(5).toDF()
      val managed  = scope.cache(df, name = "cached-df")
      val diag     = scope.diagnostics.find(_.id == managed.id)
      diag          shouldBe defined
      diag.get.name shouldBe "cached-df"
      diag.get.policy shouldBe Cache
      diag.get.ownership shouldBe Owned
    }
  }

  it should "show Materialized state after markMaterialized" in {
    PersistenceScope.use("diag-materialized") { scope =>
      val df      = spark.range(5).toDF()
      val managed = scope.cache(df, name = "m")
      // Force materialization by running an action, then mark
      managed.ds.count()
      scope.markMaterialized(managed, reason = "count")
      val diag = scope.diagnostics.find(_.id == managed.id).get
      diag.state shouldBe a[Materialized]
      diag.state.asInstanceOf[Materialized].reason shouldBe "count"
    }
  }

  it should "show Allow release decision for a leaf dataset" in {
    PersistenceScope.use("diag-allow") { scope =>
      val df      = spark.range(5).toDF()
      val managed = scope.persist(df, name = "leaf")
      val diag    = scope.diagnostics.find(_.id == managed.id).get
      diag.releaseDecision shouldBe defined
      diag.releaseDecision.get shouldBe an[Allow]
    }
  }

  it should "show Retain release decision for a parent with a live child" in {
    PersistenceScope.use("diag-retain") { scope =>
      val df     = spark.range(5).toDF()
      val parent = scope.persist(df, name = "parent")
      scope.derive(parent, name = "child")(_.filter("id > 1"))
      val diag = scope.diagnostics.find(_.id == parent.id).get
      diag.releaseDecision.get shouldBe a[Retain]
    }
  }

  it should "record parent ids in derived dataset diagnostics" in {
    PersistenceScope.use("diag-parents") { scope =>
      val df     = spark.range(5).toDF()
      val parent = scope.persist(df, name = "parent")
      val child  = scope.derive(parent, name = "child")(_.filter("id > 1"))
      val diag   = scope.diagnostics.find(_.id == child.id).get
      diag.parents should contain(parent.id)
    }
  }

  "ScopeSummary" should "count owned and borrowed datasets correctly" in {
    var s: com.jonv11.datascope.diagnostics.ScopeSummary = null
    PersistenceScope.use("summary-ownership") { scope =>
      val df = spark.range(5).toDF()
      scope.cache(df, name = "owned1")
      scope.cache(df, name = "owned2")
      scope.manage(df, name = "borrowed", ownership = Borrowed)
      s = scope.summary
    }
    s.ownedCount    shouldBe 2
    s.borrowedCount shouldBe 1
    s.totalManaged  shouldBe 3
  }

  it should "count persisted and checkpointed datasets correctly" in {
    import org.apache.spark.storage.StorageLevel
    var s: com.jonv11.datascope.diagnostics.ScopeSummary = null
    PersistenceScope.use("summary-policies", ScopeConfig(checkpointDir = Some(System.getProperty("java.io.tmpdir")))) { scope =>
      val df = spark.range(5).toDF()
      scope.cache(df, name = "cached")
      scope.persist(df, name = "persisted", level = StorageLevel.MEMORY_ONLY)
      scope.checkpoint(df, name = "checkpointed")
      s = scope.summary
    }
    s.persistedCount    shouldBe 2   // cache + persist
    s.checkpointedCount shouldBe 1
  }

  it should "count materialized datasets correctly" in {
    var s: com.jonv11.datascope.diagnostics.ScopeSummary = null
    PersistenceScope.use("summary-materialized") { scope =>
      val df = spark.range(5).toDF()
      val m1 = scope.cache(df, name = "m1")
      val m2 = scope.cache(df, name = "m2")
      m1.ds.count()
      scope.markMaterialized(m1, "count")
      s = scope.summary
    }
    s.materializedCount shouldBe 1
  }

  it should "count explicit releases separately from scope-close releases" in {
    // Save scope reference so we can call summary() AFTER close() has run.
    // Summary is read after use() returns to ensure ScopeClose releases are counted.
    var scopeRef: PersistenceScope = null
    PersistenceScope.use("summary-releases") { scope =>
      val df = spark.range(5).toDF()
      val m1 = scope.cache(df, name = "m1")
      val m2 = scope.cache(df, name = "m2")
      m1.ds.count()
      scope.release(m1)   // explicit release
      // m2 is left for scope close
      scopeRef = scope
    }
    val s = scopeRef.summary
    s.explicitReleaseCount   shouldBe 1
    s.scopeCloseReleaseCount shouldBe 1
  }

  it should "count borrowed datasets as skipped (not released)" in {
    var s: com.jonv11.datascope.diagnostics.ScopeSummary = null
    PersistenceScope.use("summary-borrowed") { scope =>
      val df = spark.range(5).toDF()
      scope.manage(df, name = "b1", ownership = Borrowed)
      scope.manage(df, name = "b2", ownership = Borrowed)
      s = scope.summary
    }
    s.borrowedSkippedCount shouldBe 2
    s.scopeCloseReleaseCount shouldBe 0
  }

  it should "include suspiciousStates warning for checkpoint dataset never materialized" in {
    var s: com.jonv11.datascope.diagnostics.ScopeSummary = null
    PersistenceScope.use(
      "summary-suspicious",
      ScopeConfig(checkpointDir = Some(System.getProperty("java.io.tmpdir")))
    ) { scope =>
      val df = spark.range(5).toDF()
      scope.checkpoint(df, name = "ckpt-never-used")
      // do NOT call markMaterialized
      s = scope.summary
    }
    s.suspiciousStates should not be empty
    s.suspiciousStates.exists(_.contains("ckpt-never-used")) shouldBe true
  }
}
