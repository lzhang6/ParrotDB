package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.apache.spark.Partitioner

class DataPartitioner(pNum:Int, pAvg:Int) extends Partitioner with Serializable{
  override def numPartitions: Int = pNum

  override def getPartition(key: Any): Int = {
    (key.asInstanceOf[Long]/pAvg).toInt

  }

  override def equals(other: scala.Any): Boolean = other match {
    case temp: DataPartitioner => temp.numPartitions == this.numPartitions
    case _ => false
  }
}
