package org.apache.spark.edu.wpi.dsrg.tscor.config

import java.io.Serializable

import org.apache.spark.edu.wpi.dsrg.tscor.stor.SketchCfg
import org.apache.spark.edu.wpi.dsrg.tscor.stor.DimenCfg
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util
import org.apache.spark.internal.Logging

abstract class AbsConfig extends Logging with Serializable {
  val cfgPath = "./etc/config.conf"

  val configMap: Map[String, String] = Util.readConfigFile(cfgPath)
  val logPath: String = configMap("logPath")

  def printCfg(): Unit

  val isTraffic: Boolean = configMap("dataset").toLowerCase.contains("traffic")
  val trafficSize: Float = configMap("trafficSize").toFloat

  val sketchCfg: SketchCfg = SketchCfg(configMap("scopeTop").toFloat,
    configMap("scopeBottom").toFloat,
    configMap("cardinality").toInt,
    configMap("blockSize").toInt)

  val dimCfg: DimenCfg = DimenCfg(configMap("width").toInt,
    configMap("height").toInt,
    configMap("widthSegLen").toInt,
    configMap("heightSegLen").toInt)
}