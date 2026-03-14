package com.jonv11.datascope.diagnostics

/** A structured summary of lifecycle events that occurred within a closed scope.
  *
  * Produced by [[com.jonv11.datascope.PersistenceScope#summary]] and emitted to the log
  * when the scope closes. Useful for auditing memory hygiene and understanding pipeline
  * resource usage.
  *
  * @param scopeName              Name of the scope.
  * @param totalManaged           Total number of datasets registered.
  * @param ownedCount             Number of Owned datasets.
  * @param borrowedCount          Number of Borrowed datasets.
  * @param sharedCount            Number of Shared datasets.
  * @param persistedCount         Number of datasets with a cache/persist policy applied.
  * @param checkpointedCount      Number of datasets with a checkpoint policy.
  * @param materializedCount      Number of datasets explicitly marked as materialized.
  * @param explicitReleaseCount   Number of datasets released by explicit `scope.release()`.
  * @param autoReleaseCount       Number of datasets released automatically after descendant stabilization.
  * @param scopeCloseReleaseCount Number of datasets released during scope close.
  * @param borrowedSkippedCount   Number of Borrowed datasets that were skipped during close.
  * @param suspiciousStates       Human-readable warnings about unexpected or inconsistent states.
  */
case class ScopeSummary(
    scopeName: String,
    totalManaged: Int,
    ownedCount: Int,
    borrowedCount: Int,
    sharedCount: Int,
    persistedCount: Int,
    checkpointedCount: Int,
    materializedCount: Int,
    explicitReleaseCount: Int,
    autoReleaseCount: Int,
    scopeCloseReleaseCount: Int,
    borrowedSkippedCount: Int,
    suspiciousStates: List[String]
) {
  /** Formatted multi-line summary string suitable for log output. */
  def formatted: String = {
    val sb = new StringBuilder
    sb.append(s"=== datascope summary: '$scopeName' ===\n")
    sb.append(s"  total managed        : $totalManaged\n")
    sb.append(s"  owned                : $ownedCount\n")
    sb.append(s"  borrowed             : $borrowedCount\n")
    sb.append(s"  shared               : $sharedCount\n")
    sb.append(s"  persisted/cached     : $persistedCount\n")
    sb.append(s"  checkpointed         : $checkpointedCount\n")
    sb.append(s"  materialized         : $materializedCount\n")
    sb.append(s"  explicit releases    : $explicitReleaseCount\n")
    sb.append(s"  auto-releases        : $autoReleaseCount\n")
    sb.append(s"  scope-close releases : $scopeCloseReleaseCount\n")
    sb.append(s"  borrowed skipped     : $borrowedSkippedCount\n")
    if (suspiciousStates.nonEmpty) {
      sb.append(s"  *** warnings ***\n")
      suspiciousStates.foreach(w => sb.append(s"    - $w\n"))
    }
    sb.toString()
  }
}
