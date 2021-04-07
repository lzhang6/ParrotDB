package org.apache.spark.edu.wpi.dsrg.tscor.config

import org.apache.spark.edu.wpi.dsrg.tscor.stor.DimenCfg
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

object ClConfig extends AbsConfig {
  val sampPercent: Double = configMap("clSampPercent").toDouble
  val knnNum: Int = configMap("clKnnNum").toInt
  val knnK: Int = configMap("clKValue").toInt
  val dataPath: String = configMap("clDataPath")

  def getQueryType: Array[String] = {
    configMap("clQueryType").split(",").map(x => x.trim.toLowerCase)
  }

  override def toString: String = {
    ("\n==> Create Query Label Configuration" +
      "\n * isTraffic          \t%b" +
      "\n * trafficSize        \t%.2f" +
      "\n * dimCfg             \t%s" +
      "\n * sampPercent        \t%.3f" +
      "\n * knnNum             \t%d" +
      "\n * kValue             \t%d" +

      "\n * dataPath           \t%s" +
      "\n * logPath            \t%s" +
      "\n").format(
      this.isTraffic,
      this.trafficSize,
      this.dimCfg.toString,
      this.sampPercent,
      this.knnNum,
      this.knnK,

      this.dataPath,
      this.logPath
    )
  }

  override def printCfg(): Unit = Util.writeLog(this.toString, logPath, isPrint = true)

  def getClass(isPrint: Boolean = false): ClConfig = {
    if (isPrint) printCfg()

    new ClConfig(
      this.isTraffic,
      this.trafficSize,
      this.dimCfg,
      this.sampPercent,
      this.knnNum,
      this.knnK,

      this.dataPath,
      this.logPath)
  }
}

class ClConfig(val isTraffic: Boolean,
               val trafficSize: Float,
               val dimCfg: DimenCfg,
               val sampPercent: Double,
               val knnNum: Int,
               val knnK: Int,

               val dataPath: String,
               val logPath: String) extends Serializable {

  def getSavePath(queryName: String): String = {

    val new_data_Path = if (dataPath.last == '/') {
      dataPath.dropRight(1)
    } else {
      dataPath
    }

    val path = if (isTraffic) {
      new_data_Path + "-label/size-" + trafficSize.toString
    } else {
      new_data_Path + "-label"
    }

    val postfix = knnNum + "-" + knnK.toString + "-NN"

    path ++ "/" + postfix
  }
}