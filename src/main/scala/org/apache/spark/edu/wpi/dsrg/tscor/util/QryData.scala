package org.apache.spark.edu.wpi.dsrg.tscor.util

import java.io.Serializable

import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql._

import scala.collection.immutable.HashSet
import scala.collection.mutable.ListBuffer


object QryData {
  def apply(spark: SparkSession): QryData = new QryData(spark)
}

class QryData(spark: SparkSession) extends Logging with Serializable {
  def knn_vector(dataPath: String,
                 localComs: Array[(String, Array[Long])],
                 dsQuery: Array[Short],
                 kValue: Int,
                 isScan: Boolean = false): Array[Long] = {
    if (isScan) {
      scan_vector(dataPath, localComs, dsQuery, kValue)
    } else {
      retrieve_then_query_vector(dataPath, localComs, dsQuery, kValue)
    }
  }

  def knn_matric(dataPath: String,
                 localComs: Array[(String, Array[Long])],
                 dsQuery: Array[Short],
                 kValue: Int,
                 isScan: Boolean = false): Array[Long] = {
    if (isScan) {
      scan_matric(dataPath, localComs, dsQuery, kValue)
    } else {
      retrieve_then_query_matric(dataPath, localComs, dsQuery, kValue)
    }
  }

  private def scan_matric(dataPath: String,
                          localComs: Array[(String, Array[Long])],
                          dsQuery: Array[Short],
                          kValue: Int): Array[Long] = {
    val paths = localComs.map { case (meta, other) => {
      val metaPid = meta.split("/")
      dataPath + "/" + metaPid(0) + "/part-" + Util.genZero(5 - metaPid(1).length) + metaPid(1)
    }
    }.mkString(",")

    spark.sparkContext.objectFile[(Long, Array[Array[Short]])](paths)
      .map { case (id, rcd) => Util.computeEuDistShort(rcd.flatten, dsQuery) }
      .takeOrdered(kValue)
  }

  private def scan_vector(dataPath: String,
                          localComs: Array[(String, Array[Long])],
                          dsQuery: Array[Short],
                          kValue: Int): Array[Long] = {
    val paths = localComs.map { case (meta, other) => {
      val metaPid = meta.split("/")
      dataPath + "/" + metaPid(0) + "/part-" + Util.genZero(5 - metaPid(1).length) + metaPid(1)
    }
    }.mkString(",")

    spark.sparkContext.objectFile[(Long, Array[Short])](paths)
      .map { case (id, rcd) => Util.computeEuDistShort(rcd, dsQuery) }
      .takeOrdered(kValue)
  }

  private def retrieve_then_query_matric(dataPath: String,
                                         localComs: Array[(String, Array[Long])],
                                         dsQuery: Array[Short],
                                         kValue: Int): Array[Long] = {
    val hm = localComs.map { case (meta, other) => {
      val metaPid = meta.split("/")
      val path = dataPath + "/" + metaPid(0) + "/part-" + Util.genZero(5 - metaPid(1).length) + metaPid(1)
      (path, HashSet(other: _*))
    }
    }

    val LB = ListBuffer.empty[RDD[Long]]

    for ((path, hs) <- hm) {
      val rdd = spark.sparkContext.objectFile[(Long, Array[Array[Short]])](path)
        .filter { case (id, rcd) => hs.contains(id) }
        .map { case (id, rcd) => Util.computeEuDistShort(rcd.flatten, dsQuery) }
      LB += rdd
    }

    spark.sparkContext.union(LB.toList).takeOrdered(kValue)
  }

  private def retrieve_then_query_vector(dataPath: String,
                                         localComs: Array[(String, Array[Long])],
                                         dsQuery: Array[Short],
                                         kValue: Int): Array[Long] = {
    val hm = localComs.map { case (meta, other) => {
      val metaPid = meta.split("/")
      val path = dataPath + "/" + metaPid(0) + "/part-" + Util.genZero(5 - metaPid(1).length) + metaPid(1)
      (path, HashSet(other: _*))
    }
    }

    val LB = ListBuffer.empty[RDD[Long]]

    for ((path, hs) <- hm) {
      val rdd = spark.sparkContext.objectFile[(Long, Array[Short])](path)
        .filter { case (id, rcd) => hs.contains(id) }
        .map { case (id, rcd) => Util.computeEuDistShort(rcd, dsQuery) }
      LB += rdd
    }

    spark.sparkContext.union(LB.toList).takeOrdered(kValue)
  }
}