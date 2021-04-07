package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.apache.spark.Partitioner

class VioPartitioner(partNum: Int) extends Partitioner {
  override def numPartitions: Int = partNum;

  override def getPartition(key: Any): Int = {
    val v = key.asInstanceOf[Int]
    if (v != -1) {
      v
    } else {
      0
    }
  }

  override def equals(other: scala.Any): Boolean = other match {
    case temp: VioPartitioner => temp.numPartitions == numPartitions
    case _ => false
  }
}
