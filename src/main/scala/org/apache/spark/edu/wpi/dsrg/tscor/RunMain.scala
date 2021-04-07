package org.apache.spark.edu.wpi.dsrg.tscor

import org.apache.spark.SparkConf
import org.apache.spark.edu.wpi.dsrg.tscor.baseline._
import org.apache.spark.edu.wpi.dsrg.tscor.config._
import org.apache.spark.edu.wpi.dsrg.tscor.corr._
import org.apache.spark.edu.wpi.dsrg.tscor.stor._
import org.apache.spark.edu.wpi.dsrg.tscor.util.{DataLoader, QryData}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

object RunMain extends Logging {
  def main(args: Array[String]): Unit = {
    val spark = initializeSparkContext()

    args(0) match {
//      case "-g" => {
//        val syn = Synthetic(spark, args(1))
//        args(1) match {
//          case "rdd" => syn.generateOneRdd(args(2).toFloat);
//          case "schema" => syn.addSchema();
//          case "ts" => syn.retrieveTs();
//          case "tsrid" => syn.retrieveTs();
//          case "model" => syn.model(1, 100);
//          case "all" => syn.execute(args(2).toFloat);
//          case _ => println("error input");
//        }
//      }
      case "-e" => Assessment(spark)
      case "-ed" => Assessment.detectOutlierPartition(args(1).toInt, args(2).toFloat, spark)
      case "-b" => Storage2(spark, args(1).toInt, args(2).toFloat)
      case "-c" => CreateLabel(spark)
      case "-q" => Query(spark)
      case "-traffic" => TrafficProcess(spark, args(1).toInt)
      case "-combine" => ToObject(spark, args(1))
      case _ => printHelpMsg()
    }
    spark.stop()
  }

  def printHelpMsg(): Unit = {
    println("Usage: configuration file is ./etc/config.conf")
    println("Generate data:  -g")
    println("Evaluate Correlation:  -e")
    println("Build index  :  -b")
    println("Create labels:  -c")
    println("Query records:  -q")
    println("evaluate time series:  -e")
    println("help -h")
  }

  private[tscor] def initializeSparkContext(): SparkSession = {
    val conf = new SparkConf().setAppName("Parrot")
    conf.set("spark.sql.parquet.compression.codec", "uncompressed")
    conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    conf.registerKryoClasses(Array(
      classOf[AssConfig],
      classOf[ClConfig],
      classOf[LogConfig],
      classOf[NoaaConfig],
      classOf[QryConfig],
      classOf[StoConfig],
      classOf[SynConfig],

      classOf[CorEvaMetric],
      classOf[HPattern],
      classOf[HRepresentation],
      classOf[QRepresentation],
      classOf[Representation],
      classOf[LPattern],
      classOf[Pattern],

      classOf[Global],
      classOf[Local],
      classOf[LocalPartitioner],
      classOf[LocalVioPartitioner],
      classOf[VioPatLocal],
      classOf[VioPairOne],
      classOf[VioPartitioner],
      classOf[QueryMetric],

      classOf[QryData],
      classOf[DataLoader]))

    val spark = SparkSession
      .builder()
      .config(conf)
      .getOrCreate()

    spark
  }
}

