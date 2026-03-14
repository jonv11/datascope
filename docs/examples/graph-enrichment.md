# Example: graph enrichment pipeline

This example walks through a complete pipeline that reads two input files, performs
normalization and canonicalization, computes connected components, and writes two enriched
output files.

## The challenge

Without datascope you need to manually decide when each intermediate is safe to unpersist.
`normalizedNodes` and `canonicalEdges` are each reused in two places — once as input to
the component algorithm, once in the output join — and `components` (the expensive
intermediate) feeds both output branches. Call `unpersist` too early and Spark recomputes;
too late and you waste executor memory for the rest of the job. With datascope, two
`markMaterialized` calls are all the lifecycle bookkeeping required.

## Pipeline topology

```
input/nodes.parquet ──► normalizedNodes (cache) ─────────────────────────────┐
                                │                                              │
                                └──► components (persist MEMORY_AND_DISK) ────┤
                                ▲                                              │
input/edges.parquet ──► canonicalEdges (cache) ───────────────────────────────┤
                                                                               │
                                              nodesEnriched ────────────────────┴──► output/nodes-enriched.parquet
                                              edgesEnriched ────────────────────────► output/edges-enriched.parquet
```

## Pipeline code

```scala
import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import com.jonv11.datascope.PersistenceScope
import com.jonv11.datascope.core.{NoPersistence, Cache, Persist}

// Domain types
case class Node(id: String, label: String)
case class Edge(src: String, dst: String, weight: Double)
case class NodeComponent(nodeId: String, componentId: Long)

// Provided externally — expensive iterative algorithm (e.g. GraphFrames or Pregel)
def computeConnectedComponents(
    nodes: Dataset[Node],
    edges: Dataset[Edge]
): Dataset[NodeComponent] = ???

val spark: SparkSession = SparkSession.active
import spark.implicits._

PersistenceScope.use("graph-enrichment") { scope =>

  // ── Step 1: Read inputs (not managed — raw parquet scans are one-shot) ──────────────
  val rawNodes: Dataset[Node] = spark.read.parquet("input/nodes.parquet").as[Node]
  val rawEdges: Dataset[Edge] = spark.read.parquet("input/edges.parquet").as[Edge]

  // ── Step 2: Normalize and canonicalize — cache because each is used twice ───────────
  // Once as input to computeConnectedComponents, once in the output join.
  // scope.cache() registers the dataset and marks it for MEMORY_AND_DISK caching.

  val normalizedNodes = scope.cache(
    rawNodes
      .withColumn("id",    lower(trim($"id")))
      .withColumn("label", trim($"label"))
      .as[Node],
    name = "normalized-nodes"
  )

  val canonicalEdges = scope.cache(
    rawEdges
      .withColumn("src", lower(trim($"src")))
      .withColumn("dst", lower(trim($"dst")))
      .withColumn("norm_src", when($"src" < $"dst", $"src").otherwise($"dst"))
      .withColumn("norm_dst", when($"src" < $"dst", $"dst").otherwise($"src"))
      .drop("src", "dst")
      .withColumnRenamed("norm_src", "src")
      .withColumnRenamed("norm_dst", "dst")
      .dropDuplicates("src", "dst")
      .as[Edge],
    name = "canonical-edges"
  )

  // ── Step 3: Compute connected components — persist because two branches consume it ──
  // derive() records normalizedNodes→components and canonicalEdges→components.
  // The scope uses these edges to know that components cannot be released until
  // both downstream consumers are done.

  val components = scope.derive(
    Seq(normalizedNodes, canonicalEdges),
    name   = "components",
    policy = Persist(StorageLevel.MEMORY_AND_DISK)
  ) {
    computeConnectedComponents(normalizedNodes.ds, canonicalEdges.ds)
  }

  // ── Step 4: Component sizes — plain Spark, not managed ───────────────────────────────
  // Pass-through aggregation on an already-persisted dataset.
  // No lifecycle benefit to managing it; its release is covered by components.

  val componentSizes = components.ds
    .groupBy("componentId")
    .count()
    .withColumnRenamed("count", "componentSize")

  // ── Step 5: Write nodes enriched with component ID and size ──────────────────────────
  // derive() records normalizedNodes→nodesEnriched and components→nodesEnriched.

  val nodesEnriched = scope.derive(
    Seq(normalizedNodes, components),
    name   = "nodes-enriched",
    policy = NoPersistence
  ) {
    normalizedNodes.ds
      .join(components.ds,  normalizedNodes.ds("id") === components.ds("nodeId"))
      .drop("nodeId")
      .join(componentSizes, "componentId")
  }

  nodesEnriched.ds.write.mode("overwrite").parquet("output/nodes-enriched.parquet")
  scope.markMaterialized(nodesEnriched, reason = "parquet write")
  // Auto-release check fires. components still has edgesEnriched as an unmatured
  // descendant → retained. normalizedNodes likewise retained.

  // ── Step 6: Write edges enriched with component ID and size ──────────────────────────
  // Edges are assigned to the component of their source node (src and dst share a
  // component in a connected-component labelling).

  val edgesEnriched = scope.derive(
    Seq(canonicalEdges, components),
    name   = "edges-enriched",
    policy = NoPersistence
  ) {
    canonicalEdges.ds
      .join(components.ds,  canonicalEdges.ds("src") === components.ds("nodeId"))
      .drop("nodeId")
      .join(componentSizes, "componentId")
  }

  edgesEnriched.ds.write.mode("overwrite").parquet("output/edges-enriched.parquet")
  scope.markMaterialized(edgesEnriched, reason = "parquet write")
  // Auto-release cascade fires here — see below.

} // scope closes; all datasets already released, nothing left to clean up
```

## What happened

After `markMaterialized(edgesEnriched)` the scope triggers its conservative auto-release
algorithm, walking up the dependency graph:

1. **`components` released** — all managed descendants (`nodesEnriched`, `edgesEnriched`)
   are now Materialized. The persisted dataset is unpersisted from `MEMORY_AND_DISK`
   immediately.
2. **`canonicalEdges` released** — now that `components` is Released, all descendants of
   `canonicalEdges` are stabilized. Cache evicted.
3. **`normalizedNodes` released** — same logic. Cache evicted.

The scope closes with every owned dataset already released. The `finally` block has nothing
left to do.

Two `markMaterialized` calls — one per write — were the only lifecycle bookkeeping required.
datascope determined when each intermediate was safe to release without any manual
`unpersist()` calls, and without the risk of releasing too early.
