package org.apache.spark.edu.wpi.dsrg.tscor.corr

import org.apache.spark.internal.Logging

class QPattern(val base: Array[Byte],
               var weight: Long,
               var radius: Int,
               var reps: Array[QRepresentation] = Array.empty[QRepresentation])
  extends Logging with Serializable {

  def this(hpat: HPattern, bitLen: Int, sketchLen: Int) {
    this(hpat.base, hpat.weight, hpat.radius)
    this.reps = hpat.getQreps(bitLen)
  }

  def getRids: Array[Long] = {
    this.reps.flatMap(_.getRids())
  }

  def getKnnWithLevel(sketch: Array[Byte], bitLen: Int): Array[(Int, Array[Long])] = {
    //    this.repshm.values
    //      .map(qrep => (Util.calL1Norm(qrep.base, sketch), qrep.getRids())).toArray

    this.reps
      .map(qrep => (qrep.base_paa.calL1Norm(sketch, bitLen = bitLen), qrep.getRids())).toArray
  }
}
