package org.apache.spark.edu.wpi.dsrg.tscor.baseline

import org.apache.spark.edu.wpi.dsrg.tscor.config.AbsConfig
import org.apache.spark.edu.wpi.dsrg.tscor.util.Util

object NoaaConfig extends AbsConfig {
  val readPath: String = configMap("NoaaReadPath");
  val savePath: String = configMap("NoaaSavePath");
  val saveTsPath: String = configMap("NoaaSaveTsPath");
  val saveTsRidPath: String = configMap("NoaaSaveTsRidPath");
  val oldSchemaPath: String = configMap("NoaaOldSchema");
  val newSchemaPath: String = configMap("NoaaNewSchema");

  val sizes: Array[Float] = configMap("NoaaSizes").split(",").map(x => x.trim.toFloat)

  override def toString: String = {
    ("\n==> Index Construction Configuration" +
      "\n * readPath      \t%s" +
      "\n * savePath      \t%s" +
      "\n * saveTsPath    \t%s" +
      "\n * saveTsRidPath \t%s" +
      "\n * oldSchemaPath \t%s" +
      "\n * newSchemaPath \t%s" +
      "\n * logPath       \t%s" +
      "\n").format(
      readPath,
      savePath,
      saveTsPath,
      saveTsRidPath,
      oldSchemaPath,
      newSchemaPath,
      logPath
    )
  }

  def printCfg(): Unit = Util.writeLog(this.toString, logPath, true)

  def getClass(isPrint: Boolean = false): NoaaConfig = {
    new NoaaConfig(
      this.readPath,
      this.savePath,
      this.saveTsPath,
      this.saveTsRidPath,
      this.oldSchemaPath,
      this.newSchemaPath,
      this.savePath,
      this.sizes,
      this.logPath)
  }
}

class NoaaConfig(val readPath: String,
                 val savePath: String,
                 val saveTsPath: String,
                 val saveTsRidPath: String,
                 val oldSchemaPath: String,
                 val newSchemaPath: String,
                 val noaaPath: String,
                 val sizes: Array[Float],
                 val logPath: String
                ) extends Serializable {}