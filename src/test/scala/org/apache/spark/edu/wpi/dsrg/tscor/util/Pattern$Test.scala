package org.apache.spark.edu.wpi.dsrg.tscor.util

import java.util.BitSet

import org.apache.spark.edu.wpi.dsrg.tscor.corr.{Pattern, Representation}
import org.apache.spark.{SparkConf, SparkContext}
import org.scalatest.FunSuite

import scala.collection.mutable.ArrayBuffer

class Pattern$Test extends FunSuite {

  test("arraybuffer size"){
    val patArry = new ArrayBuffer[Int]();

    println("size\t"+ patArry.size)

    patArry += 1;
    println("size\t"+ patArry.size)
    println(patArry.last)

    patArry += 3;
    println("size\t"+ patArry.size)
    println(patArry.last)
  }

//  ignore("getHamDistance") {
//    val r1 = new BitSet(10);
//    r1.set(5)
//    r1.set(0)
//
//    val r2 = new BitSet(10);
//    r2.set(3)
//
//    val p1 = new Pattern(r1)
//    val rep = new Representation(r2)
//
//    val hd = p1.getHamDist(rep);
//    println(s"\nhamming distance is $hd")
//  }

//  test("isViolation") {
//    val r1 = new BitSet(10);
//    r1.set(5)
//    r1.set(0)
//    r1.set(1)
//
//    val p1 = new Pattern(r1, 10)
//
//    println(p1)
//
//    println(p1.isViolation(100, 0.05F))
//    println(p1.isViolation(100, 0.15F))
//    println(p1.isViolation(100, 0.10F))
//  }

  ignore("aggregateByKey") {
    val sc = new SparkContext(new SparkConf().setAppName("TEST").setMaster("local"))


    val studentRDD = sc.parallelize(Array(
      ("Joseph", "Maths", 83), ("Joseph", "Physics", 74), ("Joseph", "Chemistry", 91), ("Joseph", "Biology", 82),
      ("Jimmy", "Maths", 69), ("Jimmy", "Physics", 62), ("Jimmy", "Chemistry", 97), ("Jimmy", "Biology", 80),
      ("Tina", "Maths", 78), ("Tina", "Physics", 73), ("Tina", "Chemistry", 68), ("Tina", "Biology", 87),
      ("Thomas", "Maths", 87), ("Thomas", "Physics", 93), ("Thomas", "Chemistry", 91), ("Thomas", "Biology", 74),
      ("Cory", "Maths", 56), ("Cory", "Physics", 65), ("Cory", "Chemistry", 71), ("Cory", "Biology", 68),
      ("Jackeline", "Maths", 86), ("Jackeline", "Physics", 62), ("Jackeline", "Chemistry", 75), ("Jackeline", "Biology", 83),
      ("Juan", "Maths", 63), ("Juan", "Physics", 69), ("Juan", "Chemistry", 64), ("Juan", "Biology", 60)), 3)


    def seqOp = (accumulator: Int, element: (String, Int)) =>
      if (accumulator > element._2) accumulator else element._2


    def combOp = (accumulator1: Int, accumulator2: Int) =>
      if (accumulator1 > accumulator2) accumulator1 else accumulator2


    val zeroVal = 0

    val aggrRDD = studentRDD.map(t => (t._1, (t._2, t._3)))
      .aggregateByKey(zeroVal)(seqOp, combOp)


    aggrRDD.collect.foreach(println)

    /*

        ///////////////////////////////////////////////////////
        // Let's Print Subject name along with Maximum Marks //
        ///////////////////////////////////////////////////////

        //Defining Seqencial Operation and Combiner Operations
        def seqOp = (accumulator: (String, Int), element: (String, Int)) =>
          if(accumulator._2 > element._2) accumulator else element

        def combOp = (accumulator1: (String, Int), accumulator2: (String, Int)) =>
          if(accumulator1._2 > accumulator2._2) accumulator1 else accumulator2

        //Zero Value: Zero value in our case will be tuple with blank subject name and 0
        val zeroVal = ("", 0)

        val aggrRDD = studentRDD.map(t => (t._1, (t._2, t._3)))
          .aggregateByKey(zeroVal)(seqOp, combOp)
        //Check the Outout
        aggrRDD.collect foreach println

    */


  }

  ignore("binaryString") {
    val k = 125
    println(k.toBinaryString)
  }

  ignore("bitset comparsion") {
    /*    val r1 = new BitSet(10);
        r1.set(5)
        r1.set(0)

        println(r1)
        println(r1.length())
        println(r1.size)
        println(r1.cardinality())
        println(r1.toLongArray.mkString(" - "))
        println(r1.toByteArray.mkString(" - "))

        println("-* "*25)*/

    val r2 = new BitSet(10);
    r2.set(65)
    r2.set(0)

    println(r2)
    println(r2.length())
    println(r2.size)
    println(r2.cardinality())
    println(r2.toLongArray.mkString(" - "))
    println(r2.toByteArray.mkString(" - "))

    println(r2.toByteArray.size)
  }

  ignore("compare") {
    val r1 = new BitSet(10);
    r1.set(66)
    r1.set(6)
    r1.set(0)

    val r2 = new BitSet(10);
    r2.set(6)
    r2.set(0)

    println(compare(r1, r2))
  }

  def compare(lhs: BitSet, rhs: BitSet): Boolean = {
    val leftArray = lhs.toLongArray
    val rightArray = rhs.toLongArray

    if (leftArray.size != rightArray.size) {
      leftArray.size < rightArray.size
    } else {
      var i = 0;

      while (i < leftArray.size && leftArray(i) == rightArray(i)) {
        i += 1
      }

      if (i != leftArray.size) {
        leftArray(i) < rightArray(i)
      } else {
        false
      }
    }
  }

  ignore("shjf") {
    val r0 = new BitSet();
    r0.set(6)
    r0.set(0)

    val r1 = new BitSet();
    r1.set(66)
    r1.set(6)
    r1.set(0)

    val r2 = new BitSet();
    r2.set(5)
    r2.set(0)

    val r3 = new BitSet();
    r3.set(6)
    r3.set(0)

    val r4 = new BitSet();
    r4.set(0)

    val r5 = new BitSet();
    r5.set(2)
    r5.set(3)

    val r6 = new BitSet();
    r6.set(66)
    r6.set(0)

    val r = List(r0, r1, r2, r3, r4, r5, r6).sortWith(compare(_, _))
    println(r.mkString(" - "))
  }

  ignore("getBaseStr"){
    val r0 = new BitSet();
    r0.set(6)
    r0.set(0)
    r0.set(66)

    println(r0.toByteArray.mkString("-"))
    println(r0.toByteArray.mkString(""))

    println("-* "*25)

    println(r0.toLongArray.mkString("-"))
    println(r0.toLongArray.mkString(""))
  }
}
