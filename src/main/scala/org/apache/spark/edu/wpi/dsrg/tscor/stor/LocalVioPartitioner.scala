package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.apache.spark.Partitioner

class LocalVioPartitioner(partNum:Int) extends Partitioner with Serializable {
  override def numPartitions: Int = partNum;

  override def getPartition(key: Any): Int = {
    key.toString.drop(6).toInt
  }

  override def equals(other: scala.Any): Boolean = other match {
    case temp: LocalVioPartitioner => temp.numPartitions == numPartitions
    case _ => false
  }
}
