package com.jonv11.datascope.cleanup

/** The outcome of a release eligibility check by [[ReleasePlanner]].
  *
  * Every decision carries a human-readable `reason` to make lifecycle choices transparent
  * and debuggable in logs and diagnostics.
  */
sealed trait ReleaseDecision {
  def reason: String
}

/** The dataset may be released. */
case class Allow(reason: String) extends ReleaseDecision

/** The dataset must be retained. */
case class Retain(reason: String) extends ReleaseDecision
