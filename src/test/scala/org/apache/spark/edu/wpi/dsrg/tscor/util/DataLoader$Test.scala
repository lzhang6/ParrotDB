package org.apache.spark.edu.wpi.dsrg.tscor.util

import java.net.URI
import java.util.BitSet

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Row, SparkSession}
import org.scalatest.FunSuite

class DataLoader$Test extends FunSuite with Logging {
  val spark = SparkSession
    .builder()
    .appName("example")
    .master("local[*]")
    .getOrCreate()




  test("read data process") {
    val path = "hdfs://localhost:9000/user/syn-meta-5-10-timeSeries-8-64-0.2-12000000-true-50-rid-output/vioVioData"

    val rowRdd2 = spark.sparkContext.objectFile[((String, Int), (BitSet, Row))](path).collect().take(10)
    rowRdd2.foreach(x => println(x._1._1, x._1._2, x._2._1, x._2._2))
  }

  test("print schema") {
    val filePath = "hdfs://localhost:9000/user/syn/syn-meta-5-2-timeSeries-4-32-0.1-500000-true-5-rid"

    val df = spark.read
      .format("parquet")
      .load(filePath)

    val coluNames = List("A", "b", "c")

    df.toDF(coluNames: _*)

    val filePath2 = "hdfs://localhost:9000/user/syn/syn-2"
    df.write.partitionBy("A").save(filePath2)
  }

  //  test("testReadSamp") {
  //    val cfg = CorConfig.getClass(true)
  //    val colPaths = getHdfsPaths2(cfg.dataPath, cfg.isClustered, cfg.percent)
  ////    val dataDF = readDataFrame(colPaths, cfg.dataPath)
  //
  //    colPaths.foreach(println(_))
  //
  //  }

  test("read one file") {
    val basePath = "/Users/lzhang6/project/TsCorExord/data/syn/Synthetic-meta-10-50-timeSeries-1-32-0.01-1000-true-5"
    val colPaths = List("/Users/lzhang6/project/TsCorExord/data/syn/Synthetic-meta-10-50-timeSeries-1-32-0.01-1000-true-5/meta=i6ewuxgZUC/*")

    import org.apache.spark.sql._
    implicit val costEncoder = Encoders.kryo[(String, Seq[Float])]

    val oneFile = spark.read
      .format("parquet")
      .option("basePath", basePath)
      .load(colPaths: _*)
      .select("meta", "timeSeries")
      .map(row => (row.getString(0), row.getSeq[Float](1))).rdd.saveAsTextFile("./data/Syn/tk4.kk")

    //      .load(basePath).select("timeSeries").map[Array[Float]](row => row.getAs[Array[Float]](0)).saveAsTextFile("./data/Syn/tk.kk")

    //    oneFile.foreach(println(_))
  }

  test("read one file-Array") {
    val basePath = "/Users/lzhang6/project/TsCorExord/data/syn/Synthetic-meta-10-50-timeSeries-1-32-0.01-1000-true-5"
    val colPaths = List("/Users/lzhang6/project/TsCorExord/data/syn/Synthetic-meta-10-50-timeSeries-1-32-0.01-1000-true-5/meta=i6ewuxgZUC/*")

    import org.apache.spark.sql._
    implicit val costEncoder = Encoders.kryo[(String, Array[Float])]

    val oneFile = spark.read
      .format("parquet")
      .option("basePath", basePath)
      .load(colPaths: _*)
      .select("meta", "timeSeries")
      .map(row => (row.getString(0), row.getAs[Array[Float]](1))).rdd.saveAsTextFile("./data/Syn/tk6.kk")

    //      .load(basePath).select("timeSeries").map[Array[Float]](row => row.getAs[Array[Float]](0)).saveAsTextFile("./data/Syn/tk.kk")

    //    oneFile.foreach(println(_))
  }

  test("read one file-Array-2") {
    val basePath = "/Users/lzhang6/project/TsCorExord/data/syn/Synthetic-meta-10-50-timeSeries-1-32-0.01-1000-true-5"
    val colPaths = List("/Users/lzhang6/project/TsCorExord/data/syn/Synthetic-meta-10-50-timeSeries-1-32-0.01-1000-true-5/meta=i6ewuxgZUC/*")

    import org.apache.spark.sql._
    implicit val costEncoder = Encoders.kryo[(String, Seq[Float])]

    val oneFile = spark.read
      .format("parquet")
      .option("basePath", basePath)
      .load(colPaths: _*)
      .select("meta", "timeSeries")
      .map(row => (row.getString(0), row.getSeq[Float](1))).rdd.map[String](k => k._2.mkString(" ")).collect()


    //      .load(basePath).select("timeSeries").map[Array[Float]](row => row.getAs[Array[Float]](0)).saveAsTextFile("./data/Syn/tk.kk")

    oneFile.foreach(println(_))
  }

  //  def getHdfsPaths2(path: String, isClustered: Boolean, percent: Float): List[String] = {
  //
  //    require(percent <= 1.0F && percent >= 0, "Sampling percent <= 1.0F && percent >= 0")
  //
  //    if (isClustered) {
  //      val fileList = Util.getHdfsFileNameList(path)
  //
  //      val sampleFilePathList = if (percent == 1.0F) {
  //        fileList
  //      } else {
  //        Random.shuffle(fileList).take((fileList.length * percent).toInt)
  //      }
  //
  //      sampleFilePathList.map(x => x + "/*")
  //    } else {
  //      //assume "Index" or other
  //      logError("==> Only support partition rather than index")
  //      List("unfinished")
  //    }
  //  }

  test("readHdfsInfo") {
    val path = "hdfs://localhost:9000/user/data"
    val fs = FileSystem.get(new URI(path), new Configuration())

    //    val p = fs.listStatus(new Path(path)).map(x => (x.getPath.toString, x.getBlockSize))
    //    p.foreach(x => println("Name: "+x._1 + "\tSize: " + x._2.toString))

    val p2 = fs.listFiles(new Path(path), true)
    while (p2.hasNext) {
      val t = p2.next()
      println("Name: " + t.getPath.toString + "\tSize: " + Util.cvtByte2M(t.getLen).toString)
    }
  }

  test("array ops") {
    val x = "A=string04/B=25/part-00000-a040d36e-76d9-41e7-b5a0-a4d4c0f03224.c000.snappy.parquet"
    val yAry = x.split("/")
    val r = x.dropRight(yAry.last.size + 1)
    println(r)
  }

  /*
    test("readHdfsInfo-2"){
    val p = new DataLoader(spark)
    val path = "hdfs://localhost:9000/user/data"
    val p2 = p.readHdfsInfo(path)
    p2.foreach(x => println(x._1 + "\t" +  x._2.toString))
  }

    test("readHdfsInfodecideLoadStrategy"){
      val p = new DataLoader(spark)
      val path = "hdfs://localhost:9000/user/tpch-ship"

      val r = p.readHdfsInfodecideLoadStrategy(path)
      println(r)
    }

  test("logical remove duplication"){
    val path = "hdfs://localhost:9000/user/syn/Synthetic-meta-10-20-timeSeries-4-32-0.1-2000-true-5-rid"
    val p2 = Util.getAllHdfsPaths(path,false)
    p2.foreach(x => println(x))

    println("-* "*15)
    val p3 = Util.getAllHdfsPaths(path)
    p3.foreach(x => println(x))
  }

  test("read df"){
    val d = new DataLoader(spark)
    val cfg = AssConfig.getClass(true)

    val filePaths = d.getHdfsPaths(cfg.dataPath, cfg.percent, false)
    val data =  d.readDataframe(filePaths, cfg.dataPath,false).collect()
    data.foreach(x => println(x))

//    val data = d.readSampleData("logical",cfg).collect()
//    data.foreach(x => println(x._1 + " : " + x._2.mkString("- ")))
  }

  test("files"){
    val d = new DataLoader(spark)
    val cfg = AssConfig.getClass(true)

    val filePaths = d.getHdfsPaths(cfg.dataPath, cfg.percent, false)
    filePaths.foreach(println(_))
    val filePaths2 = d.getHdfsPaths(cfg.dataPath, cfg.percent, true)
    filePaths2.foreach(println(_))
  }

  test("physical loading"){
    val d = new DataLoader(spark)
    val cfg = AssConfig.getClass(true)

    val filePaths = d.getHdfsPaths(cfg.dataPath, cfg.percent, false)
    val dataDF =  d.readDataframe(filePaths, cfg.dataPath,false)
    val data = d.getSampMetaTsWithPid(dataDF,cfg.lhs, cfg.rhs)
    data.foreach(x => println(x))
  }

  test("kurtosis"){
    val k = Array(1D,2,3,4,5)

    val m = new Mean()
    val r = m.evaluate(k,0,5)

    println(r)
  }
*/

  test("save schema") {
    val fields = List(
      StructField("metaValue", StringType, nullable = false),
      StructField("rid", IntegerType, nullable = false),
      StructField("timeSeries", ArrayType(FloatType, false), nullable = false),
      StructField("other", StringType, nullable = true))
    val schema = StructType(fields)

    val path = "hdfs://localhost:9000/user/schema"
    spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema).write.save(path)

    //    val a = schema.json
    //
    //
    //    val conf = new Configuration()
    //    val fs= FileSystem.get(conf)
    //    val output = fs.create(new Path("hdfs://localhost:9000/user/schema.json"))
    //    val writer = new PrintWriter(output)
    //    writer.write(a)
    //    writer.close()


    //    val writer = new PrintWriter(new File("/home/lzhang6/tsCorExord/schema.json"))
    //    val writer = new PrintWriter("hdfs:///localhost:9000/user/schema.json")
    //    writer.write(a)
    //    writer.close()
  }

  test("read schema") {
    val path = "hdfs://localhost:9000/user/schema"
    val df = spark.read.parquet(path)
    print(df.schema)
  }
}

