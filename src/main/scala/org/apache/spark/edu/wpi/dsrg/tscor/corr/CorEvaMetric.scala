package org.apache.spark.edu.wpi.dsrg.tscor.corr

class CorEvaMetric(val afi: (Float, Float),
                   val vrp: Float,
                   rcdNbr: Long,
                   colNbr: Int,
                   patNbr: Int,
                   timeDiff: Long) extends Serializable {
  override def toString(): String = {
    "afi_1: %.5f, afi_2: %.5f, Vrp: %.3f, time: %d, rcdNum: %d, metaNum:%d, patternNum: %d"
      .format(afi._1, afi._2, vrp, timeDiff, rcdNbr, colNbr, patNbr)
  }
}
