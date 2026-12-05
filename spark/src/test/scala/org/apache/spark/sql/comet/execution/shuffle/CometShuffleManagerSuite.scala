/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.sql.comet.execution.shuffle

import java.nio.ByteBuffer
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.{HashPartitioner, Partitioner, ShuffleDependency, SparkConf, SparkContext, SparkEnv, TaskContext}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.comet.{CapturedSQLConf, CometMetricNode, NativeExecContext, NativeScanPlanDataInjector, PlanDataInjector}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.storage.{ShuffleDataBlockId, ShuffleIndexBlockId}
import org.apache.spark.util.collection.OpenHashSet

import org.apache.comet.serde.OperatorOuterClass

class CometShuffleManagerSuite extends AnyFunSuite {

  private def sortShuffleTaskIdMap(
      manager: SortShuffleManager): ConcurrentHashMap[Int, OpenHashSet[Long]] = {
    val field = classOf[SortShuffleManager].getDeclaredField("taskIdMapsForShuffle")
    field.setAccessible(true)
    field.get(manager).asInstanceOf[ConcurrentHashMap[Int, OpenHashSet[Long]]]
  }

  private def withSparkContext(f: (SparkContext, CometShuffleManager) => Unit): Unit = {
    val conf = new SparkConf()
      .setMaster("local[2]")
      .setAppName("CometShuffleManagerSuite")
      .set("spark.shuffle.manager", classOf[CometShuffleManager].getName)
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    try {
      val manager = SparkEnv.get.shuffleManager.asInstanceOf[CometShuffleManager]
      f(sc, manager)
    } finally {
      sc.stop()
    }
  }

  test("extends SortShuffleManager so Spark exchanges skip extra row copies") {
    withSparkContext { (_, manager) =>
      assert(manager.isInstanceOf[SortShuffleManager])

      val needToCopy = ShuffleExchangeExec.getClass.getDeclaredMethod(
        "needToCopyObjectsBeforeShuffle",
        classOf[Partitioner])
      needToCopy.setAccessible(true)

      assert(
        !needToCopy.invoke(ShuffleExchangeExec, new HashPartitioner(10)).asInstanceOf[Boolean])
      assert(
        !needToCopy.invoke(ShuffleExchangeExec, new HashPartitioner(300)).asInstanceOf[Boolean])
      assert(
        needToCopy
          .invoke(
            ShuffleExchangeExec,
            new HashPartitioner(
              SortShuffleManager.MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE + 1))
          .asInstanceOf[Boolean])
    }
  }

  test("unregisterShuffle releases Spark shuffle taskIdMapsForShuffle entries and files") {
    withSparkContext { (sc, manager) =>
      val taskIdMap = sortShuffleTaskIdMap(manager)
      assert(manager.shuffleBlockResolver.taskIdMapsForShuffle eq taskIdMap)

      val shuffled = sc.parallelize(0 until 100, 2).map(i => (i % 5, i)).groupByKey(4)
      assert(shuffled.count() == 5)

      val shuffleId = shuffled.dependencies.collectFirst { case dep: ShuffleDependency[_, _, _] =>
        dep.shuffleId
      }.get

      val mapIds = Option(taskIdMap.get(shuffleId)).map(_.iterator.toSeq).getOrElse(Seq.empty)
      assert(mapIds.nonEmpty)
      val dataFiles = mapIds.map(id => manager.shuffleBlockResolver.getDataFile(shuffleId, id))
      val indexFiles = mapIds.map(id => manager.shuffleBlockResolver.getIndexFile(shuffleId, id))
      assert(dataFiles.forall(_.exists()))
      assert(indexFiles.forall(_.exists()))

      assert(manager.unregisterShuffle(shuffleId))
      assert(!taskIdMap.containsKey(shuffleId))
      assert(!manager.shuffleBlockResolver.taskIdMapsForShuffle.containsKey(shuffleId))
      assert(dataFiles.forall(!_.exists()))
      assert(indexFiles.forall(!_.exists()))
    }
  }

  test("shuffleBlockResolver tracks migrated blocks and deletes them on unregisterShuffle") {
    withSparkContext { (_, manager) =>
      val resolver = manager.shuffleBlockResolver
      val taskIdMap = sortShuffleTaskIdMap(manager)
      assert(resolver.taskIdMapsForShuffle != null)
      assert(resolver.taskIdMapsForShuffle eq taskIdMap)

      val shuffleId = 7488
      val mapId = 42L
      val serializerManager = SparkEnv.get.serializerManager

      val dataCallback =
        resolver.putShuffleBlockAsStream(ShuffleDataBlockId(shuffleId, mapId, 0), serializerManager)
      dataCallback.onData("stream-data", ByteBuffer.wrap(Array[Byte](1, 2, 3, 4)))
      dataCallback.onComplete("stream-data")

      val indexCallback = resolver.putShuffleBlockAsStream(
        ShuffleIndexBlockId(shuffleId, mapId, 0),
        serializerManager)
      val indexBytes = ByteBuffer.allocate(16).putLong(0L).putLong(4L)
      indexBytes.flip()
      indexCallback.onData("stream-index", indexBytes)
      indexCallback.onComplete("stream-index")

      val dataFile = resolver.getDataFile(shuffleId, mapId)
      val indexFile = resolver.getIndexFile(shuffleId, mapId)
      assert(dataFile.exists())
      assert(indexFile.exists())
      assert(Option(taskIdMap.get(shuffleId)).exists(_.contains(mapId)))

      assert(manager.unregisterShuffle(shuffleId))
      assert(!taskIdMap.containsKey(shuffleId))
      assert(!dataFile.exists())
      assert(!indexFile.exists())
    }
  }

  test("Comet shuffle getWriter tracks mapId in shared map and unregisterShuffle deletes files") {
    withSparkContext { (sc, manager) =>
      val taskIdMap = sortShuffleTaskIdMap(manager)
      val rdd = sc.parallelize(Seq((0, 0)), 1)
      val execContext = NativeExecContext(
        inputs = Seq.empty,
        numPartitions = 1,
        subqueries = Seq.empty,
        broadcastedHadoopConfForEncryption = None,
        encryptedFilePaths = Seq.empty,
        commonByKey = Map.empty,
        perPartitionByKey = Map.empty,
        shuffleScanIndices = Set.empty,
        hasScanInput = false,
        perPartitionFilePaths = Array.empty)
      val spec = NativeShuffleSpec(
        OperatorOuterClass.Operator.getDefaultInstance,
        CometMetricNode(Map.empty),
        execContext,
        CapturedSQLConf.capture())
      val dep = new CometShuffleDependency[Int, Int, Int](
        rdd,
        partitioner = new HashPartitioner(2),
        shuffleType = CometNativeShuffle,
        decodeTime = SQLMetrics.createTimingMetric(sc, "decode_time"),
        outputPartitioning = Some(HashPartitioning(Seq.empty, 2)),
        numParts = 2,
        nativeShuffleSpec = Some(spec))
      val handle = manager.registerShuffle(dep.shuffleId, dep)
      assert(handle.isInstanceOf[CometNativeShuffleHandle[_, _]])

      val mapId = 17L
      val writer = manager.getWriter[Int, Int](handle, mapId, null: TaskContext, null)
      assert(writer.isInstanceOf[CometNativeShuffleWriter[_, _]])
      assert(Option(taskIdMap.get(dep.shuffleId)).exists(_.contains(mapId)))

      val dataFile = manager.shuffleBlockResolver.getDataFile(dep.shuffleId, mapId)
      val indexFile = manager.shuffleBlockResolver.getIndexFile(dep.shuffleId, mapId)
      Files.write(dataFile.toPath, Array[Byte](1, 2, 3))
      Files.write(indexFile.toPath, Array[Byte](0, 0, 0, 0, 0, 0, 0, 0))
      assert(dataFile.exists())
      assert(indexFile.exists())

      assert(manager.unregisterShuffle(dep.shuffleId))
      assert(!taskIdMap.containsKey(dep.shuffleId))
      assert(!dataFile.exists())
      assert(!indexFile.exists())
    }
  }

  test("unregisterShuffle and stop release PlanDataInjector prepared shuffle entries") {
    PlanDataInjector.releaseAll()
    val manager = new CometShuffleManager(new SparkConf(false))
    def prepareShuffleScan(shuffleId: Int, source: String): Unit = {
      val common = OperatorOuterClass.NativeScanCommon.newBuilder().setSource(source).build()
      val scanOp = OperatorOuterClass.Operator
        .newBuilder()
        .setNativeScan(
          OperatorOuterClass.NativeScan
            .newBuilder()
            .setCommon(common)
            .setSourceKeyHash(NativeScanPlanDataInjector.sourceKeyHash(common)))
        .build()
      val key = NativeScanPlanDataInjector.getKey(scanOp).get
      val partition = OperatorOuterClass.NativeScan
        .newBuilder()
        .setFilePartition(OperatorOuterClass.SparkFilePartition.newBuilder())
        .build()
        .toByteArray
      PlanDataInjector.injectPlanDataForShuffle(
        shuffleId,
        scanOp,
        Map(key -> common.toByteArray),
        Map(key -> partition))
    }

    try {
      prepareShuffleScan(9001, "src-1")
      prepareShuffleScan(9002, "src-2")
      assert(PlanDataInjector.preparedShuffleSnapshot.contains(9001))
      assert(PlanDataInjector.preparedShuffleSnapshot.contains(9002))

      assert(manager.unregisterShuffle(9001))
      assert(!PlanDataInjector.preparedShuffleSnapshot.contains(9001))
      assert(PlanDataInjector.preparedShuffleSnapshot.contains(9002))

      manager.stop()
      assert(PlanDataInjector.preparedShuffleSnapshot.isEmpty)
    } finally {
      PlanDataInjector.releaseAll()
    }
  }
}
