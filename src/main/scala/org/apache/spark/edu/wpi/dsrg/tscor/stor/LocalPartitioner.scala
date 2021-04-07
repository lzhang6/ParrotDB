package org.apache.spark.edu.wpi.dsrg.tscor.stor

import org.apache.spark.Partitioner

import scala.collection.immutable.HashMap

class LocalPartitioner (hp: HashMap[String, Int]) extends Partitioner with Serializable {
  override def numPartitions: Int = hp.size+1;

  override def getPartition(key: Any): Int = {
    hp.get(key.asInstanceOf[String]) match {
      case Some(v) => v
      case None => 0;
    }
  }

  override def equals(other: scala.Any): Boolean = other match {
    case temp: LocalPartitioner => temp.numPartitions == this.numPartitions
    case _ => false
  }
}
