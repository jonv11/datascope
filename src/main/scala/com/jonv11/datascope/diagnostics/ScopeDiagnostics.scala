package com.jonv11.datascope.diagnostics

import com.jonv11.datascope.cleanup.ReleaseDecision
import com.jonv11.datascope.core._

/** Full diagnostic snapshot for a single managed dataset.
  *
  * Answers the following questions at a point in time:
  * - What is this dataset called?
  * - What persistence policy was applied?
  * - Who owns it?
  * - Which managed datasets is it derived from?
  * - What is its current lifecycle state?
  * - What would the planner decide about releasing it right now, and why?
  *
  * @param id             Unique resource id.
  * @param name           Human-readable name.
  * @param policy         Persistence policy.
  * @param ownership      Ownership kind.
  * @param parents        Parent resource ids (direct managed parents only).
  * @param state          Current lifecycle state.
  * @param releaseDecision The planner's current decision for this dataset, if evaluated.
  */
case class DatasetDiagnostics(
    id: ResourceId,
    name: String,
    policy: PersistencePolicy,
    ownership: Ownership,
    parents: Set[ResourceId],
    state: LifecycleState,
    releaseDecision: Option[ReleaseDecision]
)
