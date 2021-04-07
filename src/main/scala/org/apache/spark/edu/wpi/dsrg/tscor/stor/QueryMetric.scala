package org.apache.spark.edu.wpi.dsrg.tscor.stor

case class QueryMetric(block: Int,
                       candidate: Int,
                       global_level: Int,
                       local_level: Int) extends Serializable {
  override def toString: String = (
    "block:%d, " +
      "candidate:%d, " +
      "global_level:%d, " +
      "local_level:%d").format(
    block,
    candidate,
    global_level,
    local_level
  )
}
