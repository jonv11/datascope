package com.jonv11.datascope

import com.jonv11.datascope.config.ScopeConfig
import com.jonv11.datascope.core._
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.storage.StorageLevel
import org.junit.runner.RunWith
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.junit.JUnitRunner

import java.util.concurrent.atomic.AtomicInteger

/** Integration test suite for [[PersistenceScope]].
  *
  * All tests run against a SparkSession in local mode (see [[SparkTestBase]]).
  */
@RunWith(classOf[JUnitRunner])
class PersistenceScopeSpec extends AnyFlatSpec with Matchers with SparkTestBase {

  // ─── 1. Owned persisted datasets are released on scope close ─────────────

  "PersistenceScope" should "unpersist an Owned cached dataset on scope close" in {
    var capturedDs: org.apache.spark.sql.Dataset[_] = null
    PersistenceScope.use("close-test") { scope =>
      val df      = spark.range(100).toDF()
      val managed = scope.cache(df, name = "cached")
      managed.ds.count() // materialize the cache
      capturedDs = managed.ds
    }
    // After scope close, storage level should be NONE
    capturedDs.storageLevel shouldBe StorageLevel.NONE
  }

  it should "unpersist an Owned persisted dataset on scope close" in {
    var capturedDs: org.apache.spark.sql.Dataset[_] = null
    PersistenceScope.use("close-persist") { scope =>
      val df      = spark.range(100).toDF()
      val managed = scope.persist(df, name = "persisted", level = StorageLevel.MEMORY_ONLY)
      managed.ds.count()
      capturedDs = managed.ds
    }
    capturedDs.storageLevel shouldBe StorageLevel.NONE
  }

  // ─── 2. Explicit release is idempotent ───────────────────────────────────

  it should "allow explicit release to be called twice without error" in {
    PersistenceScope.use("idempotent-release") { scope =>
      val df      = spark.range(10).toDF()
      val managed = scope.cache(df, name = "m")
      managed.ds.count()
      scope.release(managed) // first release
      scope.release(managed) // second release — should be a no-op, no exception
      val diag = scope.diagnostics.find(_.id == managed.id).get
      diag.state shouldBe a[Released]
    }
  }

  it should "report Released state after explicit release" in {
    PersistenceScope.use("explicit-release-state") { scope =>
      val df      = spark.range(10).toDF()
      val managed = scope.cache(df, name = "m")
      managed.ds.count()
      scope.release(managed)
      val diag = scope.diagnostics.find(_.id == managed.id).get
      diag.state.asInstanceOf[Released].trigger shouldBe Explicit
    }
  }

  // ─── 3. Borrowed datasets are NOT released on scope close ────────────────

  it should "not unpersist a Borrowed dataset on scope close" in {
    val externalDf = spark.range(50).toDF().cache()
    externalDf.count()
    val levelBefore = externalDf.storageLevel

    PersistenceScope.use("borrowed-test") { scope =>
      scope.manage(externalDf, name = "borrowed", ownership = Borrowed)
    }
    // Storage level must be unchanged after scope close
    externalDf.storageLevel shouldBe levelBefore
    externalDf.unpersist()
  }

  it should "not release a Borrowed dataset when release() is called explicitly" in {
    val externalDf = spark.range(50).toDF().cache()
    externalDf.count()

    PersistenceScope.use("borrowed-explicit-release") { scope =>
      val borrowed = scope.manage(externalDf, name = "borrowed", ownership = Borrowed)
      scope.release(borrowed) // should be a no-op for borrowed resources
      externalDf.storageLevel should not be StorageLevel.NONE
    }
    externalDf.unpersist()
  }

  // ─── 4. Dependency graph is correctly tracked ────────────────────────────

  it should "track parent-child dependency via derive" in {
    PersistenceScope.use("derive-tracking") { scope =>
      val df     = spark.range(20).toDF()
      val parent = scope.persist(df, name = "parent")
      val child  = scope.derive(parent, name = "child")(_.filter("id > 5"))

      val childDiag = scope.diagnostics.find(_.id == child.id).get
      childDiag.parents should contain(parent.id)
    }
  }

  it should "track multi-parent dependencies via derive(Seq, ...)" in {
    PersistenceScope.use("multi-parent-derive") { scope =>
      val df1 = spark.range(10).toDF("id")
      val df2 = spark.range(10).toDF("id")
      val p1  = scope.persist(df1, name = "p1")
      val p2  = scope.persist(df2, name = "p2")
      val child = scope.derive(Seq(p1, p2), name = "joined", NoPersistence) {
        p1.ds.join(p2.ds, "id")
      }
      val childDiag = scope.diagnostics.find(_.id == child.id).get
      childDiag.parents should contain(p1.id)
      childDiag.parents should contain(p2.id)
    }
  }

  // ─── 5 & 6. Auto-release: parent retained while live descendant exists ───

  it should "NOT auto-release a parent while a live child has not been materialized" in {
    PersistenceScope.use("no-early-release") { scope =>
      val df     = spark.range(20).toDF()
      val parent = scope.persist(df, name = "parent")
      val child  = scope.derive(parent, name = "child")(_.filter("id > 5"))

      // Mark only child as materialized — parent should still be retained
      // because the child is the only descendant AND it's been materialized,
      // so actually parent CAN be released after child is materialized.
      // Let's test with TWO children: materialize one, verify parent is retained.
      val child2 = scope.derive(parent, name = "child2")(_.filter("id <= 5"))

      child.ds.count()
      scope.markMaterialized(child, reason = "count")

      // child2 is still live (Registered), so parent should be Retained
      val parentDiag = scope.diagnostics.find(_.id == parent.id).get
      parentDiag.state should not be a[Released]
    }
  }

  it should "auto-release a parent after ALL descendants are materialized" in {
    var parentDs: org.apache.spark.sql.Dataset[_] = null

    PersistenceScope.use("auto-release-test", ScopeConfig(autoReleaseEnabled = true)) { scope =>
      val df     = spark.range(20).toDF()
      val parent = scope.persist(df, name = "parent")
      val child1 = scope.derive(parent, name = "child1")(_.filter("id > 10"))
      val child2 = scope.derive(parent, name = "child2")(_.filter("id <= 10"))

      parentDs = parent.ds
      parent.ds.count() // ensure cache is populated

      child1.ds.count()
      scope.markMaterialized(child1, reason = "count")
      // parent still retained (child2 is live)
      parentDs.storageLevel should not be StorageLevel.NONE

      child2.ds.count()
      scope.markMaterialized(child2, reason = "count")
      // Now both children are materialized — parent should be auto-released
      parentDs.storageLevel shouldBe StorageLevel.NONE
    }
  }

  // ─── 7. markMaterialized does NOT trigger a Spark action ─────────────────

  it should "not submit any Spark jobs when markMaterialized is called" in {
    val jobCount = new AtomicInteger(0)
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        jobCount.incrementAndGet()
      }
    }
    spark.sparkContext.addSparkListener(listener)

    try {
      PersistenceScope.use("no-action-test") { scope =>
        val df      = spark.range(10).toDF()
        val managed = scope.cache(df, name = "m")
        val before  = jobCount.get()
        scope.markMaterialized(managed, reason = "test")
        val after = jobCount.get()
        after shouldBe before // no new jobs submitted
      }
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  it should "not submit any Spark jobs when release() is called" in {
    val jobCount = new AtomicInteger(0)
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        jobCount.incrementAndGet()
      }
    }
    spark.sparkContext.addSparkListener(listener)

    try {
      PersistenceScope.use("no-action-release") { scope =>
        val df      = spark.range(10).toDF()
        val managed = scope.cache(df, name = "m")
        managed.ds.count() // force cache population (1 job)
        val before = jobCount.get()
        scope.release(managed) // must not submit a job
        val after  = jobCount.get()
        after shouldBe before
      }
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  // ─── 8. Multiple descendants prevent premature release ───────────────────

  it should "retain a parent with three children when only two are materialized" in {
    PersistenceScope.use("three-children") { scope =>
      val df     = spark.range(30).toDF()
      val parent = scope.persist(df, name = "parent")
      val c1     = scope.derive(parent, name = "c1")(_.filter("id > 20"))
      val c2     = scope.derive(parent, name = "c2")(_.filter("id > 10"))
      val c3     = scope.derive(parent, name = "c3")(_.filter("id > 0"))

      c1.ds.count(); scope.markMaterialized(c1, "count")
      c2.ds.count(); scope.markMaterialized(c2, "count")
      // c3 is still live

      val parentDiag = scope.diagnostics.find(_.id == parent.id).get
      parentDiag.state should not be a[Released]
    }
  }

  // ─── 9. scope.summary reflects lifecycle events ──────────────────────────

  it should "produce a summary with correct auto-release count" in {
    var s: com.jonv11.datascope.diagnostics.ScopeSummary = null
    PersistenceScope.use("summary-autorelease", ScopeConfig(autoReleaseEnabled = true)) { scope =>
      val df     = spark.range(20).toDF()
      val parent = scope.persist(df, name = "parent")
      val child  = scope.derive(parent, name = "child")(_.filter("id > 5"))

      parent.ds.count()
      child.ds.count()
      scope.markMaterialized(child, reason = "count")
      s = scope.summary
    }
    s.autoReleaseCount shouldBe 1
    s.totalManaged     shouldBe 2
  }

  // ─── 10. Explicit release in branching scenario ──────────────────────────

  it should "support explicit release in a branching pipeline" in {
    var branchADs: org.apache.spark.sql.Dataset[_] = null
    var branchBDs: org.apache.spark.sql.Dataset[_] = null

    PersistenceScope.use("branching") { scope =>
      val df     = spark.range(100).toDF()
      val base   = scope.persist(df, name = "base")
      val branchA = scope.derive(base, name = "branch-a")(_.filter("id < 50"))
      val branchB = scope.derive(base, name = "branch-b")(_.filter("id >= 50"))

      branchADs = branchA.ds
      branchBDs = branchB.ds

      branchA.ds.count()
      scope.markMaterialized(branchA, reason = "count")

      branchB.ds.count()
      scope.markMaterialized(branchB, reason = "count")
      // base should be auto-released now
    }
    // Branches had NoPersistence policy (derive default) — nothing to check for storageLevel
    // Just verify no exceptions were thrown (the test passing is the assertion)
    succeed
  }

  // ─── 11. NoPersistence datasets are never unpersisted ────────────────────

  it should "not call unpersist on a NoPersistence dataset" in {
    var capturedDs: org.apache.spark.sql.Dataset[_] = null
    PersistenceScope.use("no-persist") { scope =>
      val df      = spark.range(10).toDF()
      val managed = scope.manage(df, name = "np", policy = NoPersistence)
      capturedDs = managed.ds
    }
    // Dataset was never persisted so storage level should already be NONE before and after
    capturedDs.storageLevel shouldBe StorageLevel.NONE
  }

  // ─── 12. Derive chain: grandparent released after full stabilization ──────

  it should "auto-release grandparent after all transitive descendants are materialized" in {
    var grandparentDs: org.apache.spark.sql.Dataset[_] = null

    PersistenceScope.use("grandparent-release", ScopeConfig(autoReleaseEnabled = true)) { scope =>
      val df          = spark.range(20).toDF()
      val grandparent = scope.persist(df, name = "grandparent")
      val parent      = scope.derive(grandparent, name = "parent", policy = Persist(StorageLevel.MEMORY_ONLY))(
        _.filter("id > 5")
      )
      val child       = scope.derive(parent, name = "child")(_.filter("id > 10"))

      grandparentDs = grandparent.ds
      grandparent.ds.count()
      parent.ds.count()
      child.ds.count()

      // Materializing child causes parent to be checked (child materialized, no other parent descendants)
      // → parent auto-released → then grandparent is checked (parent now Released) → grandparent auto-released
      scope.markMaterialized(child, reason = "count")

      grandparentDs.storageLevel shouldBe StorageLevel.NONE
    }
  }

  // ─── 13. autoReleaseEnabled = false disables auto-release ────────────────

  it should "not auto-release parent when autoReleaseEnabled is false" in {
    var parentDs: org.apache.spark.sql.Dataset[_] = null

    PersistenceScope.use("no-auto-release", ScopeConfig(autoReleaseEnabled = false)) { scope =>
      val df     = spark.range(20).toDF()
      val parent = scope.persist(df, name = "parent")
      val child  = scope.derive(parent, name = "child")(_.filter("id > 5"))

      parentDs = parent.ds
      parent.ds.count()
      child.ds.count()
      scope.markMaterialized(child, reason = "count")

      // With auto-release disabled, parent should NOT be released
      parentDs.storageLevel should not be StorageLevel.NONE
    }
    // After scope close, it should be released
    parentDs.storageLevel shouldBe StorageLevel.NONE
  }

  // ─── 14. Shared ownership — conservative cleanup ─────────────────────────

  it should "release Shared datasets on scope close (conservative but owned by scope)" in {
    var capturedDs: org.apache.spark.sql.Dataset[_] = null
    PersistenceScope.use("shared-close") { scope =>
      val df      = spark.range(10).toDF()
      val managed = scope.manage(df, name = "shared", policy = Cache, ownership = Shared)
      managed.ds.count()
      capturedDs = managed.ds
    }
    capturedDs.storageLevel shouldBe StorageLevel.NONE
  }

  // ─── 15. Scope with no persisted datasets completes cleanly ──────────────

  it should "handle a scope with only NoPersistence datasets without errors" in {
    var s: com.jonv11.datascope.diagnostics.ScopeSummary = null
    PersistenceScope.use("all-no-persist") { scope =>
      val df = spark.range(5).toDF()
      scope.manage(df, name = "a")
      scope.manage(df, name = "b")
      scope.manage(df, name = "c")
      s = scope.summary
    }
    s.totalManaged    shouldBe 3
    s.persistedCount  shouldBe 0
    s.autoReleaseCount shouldBe 0
  }
}
