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

package org.apache.comet.serde.operator

import java.nio.file.Files

import scala.jdk.CollectionConverters._

import org.scalatest.funsuite.AnyFunSuite

import org.apache.hadoop.conf.Configuration
import org.apache.parquet.example.data.simple.SimpleGroup
import org.apache.parquet.hadoop.example.{ExampleParquetWriter, GroupWriteSupport}
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.MessageTypeParser
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.comet.{CometNativeScanExec, CometScanExec}
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType, MetadataBuilder, StringType, StructField, StructType}

import org.apache.comet.CometConf
import org.apache.comet.CometSparkSessionExtensions.isSpark41Plus
import org.apache.comet.parquet.CometParquetUtils
import org.apache.comet.rules.CometScanRule
import org.apache.comet.serde.OperatorOuterClass.{NativeScanCommon, Operator}

class CometNativeScanSuite extends AnyFunSuite {

  import CometNativeScan.{constantMetadataFieldPrefix, uniqueConstantMetadataFields}

  test("native data schema preserves table root field ids and projection indexes") {
    val nestedType = StructType(Seq(StructField("a", IntegerType), StructField("b", StringType)))
    val partitionSchema = StructType(Seq(StructField("part", StringType)))

    Seq(true, false).foreach { hasFieldId =>
      val metadata = new MetadataBuilder()
      if (hasFieldId) {
        metadata.putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 2L)
      }
      val root = StructField("renamed", nestedType, nullable = false, metadata = metadata.build())
      val dataSchema =
        StructType(
          Seq(StructField("unrequested", LongType), root, StructField("id", IntegerType)))
      val requiredRoot = root.copy(dataType = StructType(Seq(nestedType("a"))), nullable = true)
      val requiredSchema = StructType(Seq(dataSchema("id"), requiredRoot))
      val output = (requiredSchema.fields ++ partitionSchema.fields).map { field =>
        AttributeReference(field.name, field.dataType, field.nullable, field.metadata)()
      }.toSeq
      val conf = new SQLConf
      conf.setConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED, true)
      val common = CometNativeScan
        .buildNativeScanCommon(
          source = "test",
          output = output,
          requiredSchema = requiredSchema,
          dataSchema = dataSchema,
          partitionSchema = partitionSchema,
          fileConstantMetadataColumns = Seq.empty,
          dataFilters = Seq.empty,
          objectStoreOptions = Map.empty,
          hadoopConf = new Configuration(false),
          conf = conf)
        .get
        .build()

      val serializedRoot = common.getDataSchema(1)
      val fieldIdKey = CometParquetUtils.PARQUET_FIELD_ID_META_KEY
      assert(serializedRoot.getMetadataMap.containsKey(fieldIdKey) == hasFieldId)
      if (hasFieldId) {
        assert(serializedRoot.getMetadataMap.get(fieldIdKey) == "2")
      }
      // Replacing the whole field with requiredRoot would lose the table's type and nullability.
      assert(serializedRoot.getDataType == schema2Proto(Seq(root)).head.getDataType)
      assert(!serializedRoot.getNullable)
      assert(
        common.getDataSchemaList.asScala.map(_.getName).toSeq ==
          Seq("unrequested", "renamed", "id"))
      assert(common.getRequiredSchemaList.asScala.toSeq == schema2Proto(requiredSchema))
      assert(common.getProjectionVectorList.asScala.toSeq == Seq(2L, 1L, 3L))
    }
  }

  test("uniqueConstantMetadataFields prefixes metadata column names") {
    val fields = uniqueConstantMetadataFields(
      Seq(
        AttributeReference("file_size", LongType)(),
        AttributeReference("file_path", StringType)()),
      Set("id", "part"))
    assert(fields.map(_.name) ==
      Seq(s"${constantMetadataFieldPrefix}file_size", s"${constantMetadataFieldPrefix}file_path"))
    assert(fields.map(_.dataType) == Seq(LongType, StringType))
  }

  test("uniqueConstantMetadataFields uniquifies against colliding column names") {
    // DataFusion substitutes partition constants by name, so a user or partition column
    // that already uses the prefixed name must not receive the metadata value.
    val colliding = s"${constantMetadataFieldPrefix}file_size"
    val fields = uniqueConstantMetadataFields(
      Seq(AttributeReference("file_size", LongType)()),
      Set("id", colliding, colliding + "_"))
    assert(fields.map(_.name) == Seq(colliding + "__"))
  }

  private def deleteRecursively(file: java.io.File): Unit = {
    if (file.isDirectory) {
      Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    }
    file.delete()
  }

  private def withLocalSparkSession(f: SparkSession => Unit): Unit = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    val warehouseDir = Files.createTempDirectory("comet-native-scan-warehouse").toFile
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("CometNativeScanSuite")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", warehouseDir.toURI.toString)
      .config(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
      .config(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
      .getOrCreate()
    try {
      f(spark)
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      deleteRecursively(warehouseDir)
    }
  }

  private def withTempParquetFile(schemaStr: String)(writeRows: (
      org.apache.parquet.schema.MessageType,
      org.apache.parquet.hadoop.ParquetWriter[org.apache.parquet.example.data.Group]) => Unit)(
      f: String => Unit): Unit = {
    val dir = Files.createTempDirectory("comet-native-scan-suite").toFile
    try {
      val file = new java.io.File(dir, "part-0.parquet")
      val schema = MessageTypeParser.parseMessageType(schemaStr.replace("\r\n", "\n").trim)
      val conf = new Configuration()
      GroupWriteSupport.setSchema(schema, conf)
      val writer = ExampleParquetWriter
        .builder(new LocalOutputFile(file.toPath))
        .withConf(conf)
        .build()
      try {
        writeRows(schema, writer)
      } finally {
        writer.close()
      }
      f(file.toURI.toString)
    } finally {
      deleteRecursively(dir)
    }
  }

  private def extractFileScan(plan: SparkPlan): FileSourceScanExec = {
    val unwrapped = plan match {
      case aqe: AdaptiveSparkPlanExec => aqe.initialPlan
      case other => other
    }
    unwrapped
      .collect { case scan: FileSourceScanExec => scan }
      .headOption
      .getOrElse(fail(s"Expected FileSourceScanExec in plan:\n$unwrapped"))
  }

  private def applyScanRule(session: SparkSession, fileScan: FileSourceScanExec): SparkPlan = {
    val conf = session.sessionState.conf
    val prevEnabled = conf.getConfString(CometConf.COMET_ENABLED.key, null)
    val prevExecEnabled = conf.getConfString(CometConf.COMET_EXEC_ENABLED.key, null)
    conf.setConfString(CometConf.COMET_ENABLED.key, "true")
    conf.setConfString(CometConf.COMET_EXEC_ENABLED.key, "true")
    try {
      SQLConf.withExistingConf(conf) {
        CometScanRule(session).transformV1Scan(fileScan, fileScan, _ => Set.empty)
      }
    } finally {
      if (prevEnabled == null) conf.unsetConf(CometConf.COMET_ENABLED.key)
      else conf.setConfString(CometConf.COMET_ENABLED.key, prevEnabled)
      if (prevExecEnabled == null) conf.unsetConf(CometConf.COMET_EXEC_ENABLED.key)
      else conf.setConfString(CometConf.COMET_EXEC_ENABLED.key, prevExecEnabled)
    }
  }

  private def convertNativeScan(
      session: SparkSession,
      fileScan: FileSourceScanExec): (CometScanExec, Operator, NativeScanCommon) = {
    val transformed = applyScanRule(session, fileScan)
    val cometScan = transformed match {
      case scan: CometScanExec => scan
      case other => fail(s"Expected CometScanExec, got $other")
    }
    val nativeOp = SQLConf.withExistingConf(session.sessionState.conf) {
      CometNativeScan
        .convert(cometScan, Operator.newBuilder())
        .getOrElse(fail("Expected CometNativeScan.convert to succeed"))
    }
    (cometScan, nativeOp, nativeOp.getNativeScan.getCommon)
  }

  test(
    "V1 native scan uses relation owner's caseSensitive setting while SQL analysis uses " +
      "querying session") {
    withLocalSparkSession { spark =>
      withTempParquetFile("""
          |message root {
          |  optional int64 id;
          |  optional int64 match_id;
          |  optional int64 ts (TIMESTAMP_MILLIS);
          |}
          |""".stripMargin) { (schema, writer) =>
        val row = new SimpleGroup(schema)
        row.add(0, 0L)
        row.add(1, 0L)
        row.add(2, 0L)
        writer.write(row)
      } { path =>
        Seq((true, false), (false, true)).foreach {
          case (ownerCaseSensitive, queryCaseSensitive) =>
            val owner = spark.newSession()
            val viewName = s"case_view_${ownerCaseSensitive}_$queryCaseSensitive"
            owner.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
            owner.conf.set(SQLConf.CASE_SENSITIVE.key, ownerCaseSensitive.toString)
            spark.conf.set(SQLConf.CASE_SENSITIVE.key, queryCaseSensitive.toString)
            owner.read
              .schema("id long, match_id long, TS timestamp")
              .parquet(path)
              .createOrReplaceGlobalTempView(viewName)
            try {
              // SQL analysis retains the querying session's case sensitivity.
              if (queryCaseSensitive) {
                assertThrows[AnalysisException] {
                  spark.sql(s"SELECT ts FROM global_temp.$viewName")
                }
              } else {
                val lowerScan = extractFileScan(
                  spark
                    .sql(s"SELECT ts FROM global_temp.$viewName WHERE id <=> match_id")
                    .queryExecution
                    .executedPlan)
                val (_, _, lowerCommon) = convertNativeScan(spark, lowerScan)
                assert(lowerCommon.getCaseSensitive == ownerCaseSensitive)
              }

              val fileScan = extractFileScan(
                spark
                  .sql(s"SELECT TS FROM global_temp.$viewName WHERE id <=> match_id")
                  .queryExecution
                  .executedPlan)
              val (_, _, common) = convertNativeScan(spark, fileScan)
              assert(common.getCaseSensitive == ownerCaseSensitive)
            } finally {
              spark.catalog.dropGlobalTempView(viewName)
              spark.conf.unset(SQLConf.CASE_SENSITIVE.key)
            }
        }
      }
    }
  }

  test("V1 native scan uses relation owner's filterPushdown setting") {
    withLocalSparkSession { spark =>
      withTempParquetFile("""
          |message root {
          |  optional int64 id;
          |  optional group s {
          |    optional int32 k;
          |    optional int64 ts (TIMESTAMP_MILLIS);
          |  }
          |}
          |""".stripMargin) { (schema, writer) =>
        val row = new SimpleGroup(schema)
        row.add(0, 0L)
        val nested = row.addGroup(1)
        nested.add(0, 0)
        nested.add(1, 0L)
        writer.write(row)
      } { path =>
        spark.conf.set(SQLConf.NESTED_PREDICATE_PUSHDOWN_FILE_SOURCE_LIST.key, "parquet")
        Seq((true, false), (false, true)).foreach { case (ownerPushdown, queryPushdown) =>
          val owner = spark.newSession()
          val viewName = s"pushdown_view_${ownerPushdown}_$queryPushdown"
          val lookupView = s"lookup_view_${ownerPushdown}_$queryPushdown"
          owner.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
          owner.conf.set(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key, ownerPushdown.toString)
          spark.conf.set(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key, queryPushdown.toString)
          owner.read.parquet(path).createOrReplaceGlobalTempView(viewName)
          spark.range(1).createOrReplaceTempView(lookupView)
          try {
            val fileScan = extractFileScan(
              spark
                .sql(s"SELECT s.ts FROM global_temp.$viewName WHERE s.k < 0")
                .queryExecution
                .executedPlan)
            assert(fileScan.dataFilters.nonEmpty)
            val (_, _, common) = convertNativeScan(spark, fileScan)
            assert(common.getHasDataFilters == ownerPushdown)
            assert((common.getDataFiltersCount > 0) == ownerPushdown)

            // Execution-time scalar subquery filter pushdown in CometNativeScanExec must also
            // follow the relation owner's filterPushdown setting.
            val subqScan = extractFileScan(
              spark
                .sql(s"SELECT s.ts FROM global_temp.$viewName " +
                  s"WHERE id = (SELECT max(id) FROM $lookupView)")
                .queryExecution
                .executedPlan)
            val (cometScan, nativeOp, _) = convertNativeScan(spark, subqScan)
            val nativeExec = CometNativeScanExec(nativeOp, subqScan, spark, cometScan)
            val runtimeCommon = SQLConf.withExistingConf(spark.sessionState.conf) {
              NativeScanCommon.parseFrom(nativeExec.commonData)
            }
            assert(runtimeCommon.getHasDataFilters == ownerPushdown)
            assert((runtimeCommon.getDataFiltersCount > 0) == ownerPushdown)
          } finally {
            spark.catalog.dropGlobalTempView(viewName)
            spark.catalog.dropTempView(lookupView)
            spark.conf.unset(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key)
          }
        }
      }
    }
  }

  test("V1 native scan planning and conf flags follow relation owner's reader settings") {
    withLocalSparkSession { spark =>
      withTempParquetFile("""
          |message root {
          |  optional int64 a = 1;
          |  optional int64 b = 2;
          |}
          |""".stripMargin) { (schema, writer) =>
        val row = new SimpleGroup(schema)
        row.add(0, 1L)
        row.add(1, 2L)
        writer.write(row)
      } { path =>
        // Session timezone and field-id flags in NativeScanCommon follow owner.
        Seq(
          ("America/Los_Angeles", "UTC", true, false),
          ("UTC", "America/Los_Angeles", false, true)).foreach {
          case (ownerTz, queryTz, ownerFieldId, queryFieldId) =>
            val owner = spark.newSession()
            val viewName = s"flags_view_${ownerFieldId}_$queryFieldId"
            val returnNullKey = "spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing"
            owner.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
            owner.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, ownerTz)
            owner.conf.set(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key, ownerFieldId.toString)
            owner.conf.set(SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key, (!ownerFieldId).toString)
            owner.conf.set(returnNullKey, ownerFieldId.toString)
            spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, queryTz)
            spark.conf.set(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key, queryFieldId.toString)
            spark.conf.set(SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key, (!queryFieldId).toString)
            spark.conf.set(returnNullKey, queryFieldId.toString)

            val fieldIdSchema = StructType(
              Seq(
                StructField(
                  "col_a",
                  LongType,
                  nullable = true,
                  new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 1L).build())))
            owner.read.schema(fieldIdSchema).parquet(path).createOrReplaceGlobalTempView(viewName)
            try {
              val fileScan = extractFileScan(
                spark.sql(s"SELECT col_a FROM global_temp.$viewName").queryExecution.executedPlan)
              val (_, _, common) = convertNativeScan(spark, fileScan)
              assert(common.getSessionTimezone == ownerTz)
              assert(common.getUseFieldId == ownerFieldId)
              assert(common.getRequireFieldIds == ownerFieldId)
              if (isSpark41Plus) {
                assert(common.getReturnNullStructIfAllFieldsMissing == ownerFieldId)
              }
            } finally {
              spark.catalog.dropGlobalTempView(viewName)
              spark.conf.unset(SQLConf.SESSION_LOCAL_TIMEZONE.key)
              spark.conf.unset(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key)
              spark.conf.unset(SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key)
              spark.conf.unset(returnNullKey)
            }
        }

        // Vectorized reader gate in CometScanRule follows owner.
        Seq((false, true), (true, false)).foreach { case (ownerVectorized, queryVectorized) =>
          val owner = spark.newSession()
          val viewName = s"vec_view_${ownerVectorized}_$queryVectorized"
          owner.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
          owner.conf.set(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key, ownerVectorized.toString)
          spark.conf.set(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key, queryVectorized.toString)
          owner.read.parquet(path).createOrReplaceGlobalTempView(viewName)
          try {
            val fileScan = extractFileScan(
              spark.sql(s"SELECT a FROM global_temp.$viewName").queryExecution.executedPlan)
            val transformed = applyScanRule(spark, fileScan)
            assert(transformed.isInstanceOf[CometScanExec] == ownerVectorized)
          } finally {
            spark.catalog.dropGlobalTempView(viewName)
            spark.conf.unset(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key)
          }
        }

        // INT96 timestamp conversion gate in CometNativeScan.isSupported follows owner.
        Seq((true, false), (false, true)).foreach { case (ownerInt96Conv, queryInt96Conv) =>
          val owner = spark.newSession()
          val viewName = s"int96_view_${ownerInt96Conv}_$queryInt96Conv"
          owner.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
          owner.conf.set(SQLConf.PARQUET_INT96_TIMESTAMP_CONVERSION.key, ownerInt96Conv.toString)
          spark.conf.set(SQLConf.PARQUET_INT96_TIMESTAMP_CONVERSION.key, queryInt96Conv.toString)
          owner.read.parquet(path).createOrReplaceGlobalTempView(viewName)
          try {
            val fileScan = extractFileScan(
              spark.sql(s"SELECT a FROM global_temp.$viewName").queryExecution.executedPlan)
            val transformed = applyScanRule(spark, fileScan)
            assert(transformed.isInstanceOf[CometScanExec] == !ownerInt96Conv)
          } finally {
            spark.catalog.dropGlobalTempView(viewName)
            spark.conf.unset(SQLConf.PARQUET_INT96_TIMESTAMP_CONVERSION.key)
          }
        }

        // Duplicate field ID check in CometScanTypeChecker and CometNativeScan follows owner.
        Seq((true, false), (false, true)).foreach { case (ownerFieldId, queryFieldId) =>
          val owner = spark.newSession()
          val viewName = s"dup_id_view_${ownerFieldId}_$queryFieldId"
          owner.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
          owner.conf.set(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key, ownerFieldId.toString)
          spark.conf.set(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key, queryFieldId.toString)
          val dupIdMeta =
            new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 1L).build()
          val dupIdSchema = StructType(
            Seq(
              StructField("x", LongType, nullable = true, dupIdMeta),
              StructField("y", LongType, nullable = true, dupIdMeta)))
          owner.read.schema(dupIdSchema).parquet(path).createOrReplaceGlobalTempView(viewName)
          try {
            val fileScan = extractFileScan(
              spark.sql(s"SELECT x, y FROM global_temp.$viewName").queryExecution.executedPlan)
            val transformed = applyScanRule(spark, fileScan)
            assert(transformed.isInstanceOf[CometScanExec] == !ownerFieldId)
          } finally {
            spark.catalog.dropGlobalTempView(viewName)
            spark.conf.unset(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key)
          }
        }

        // Case-insensitive duplicate field-name check in CometNativeScan follows owner.
        Seq((false, true), (true, false)).foreach {
          case (ownerCaseSensitive, queryCaseSensitive) =>
            val owner = spark.newSession()
            val viewName = s"dup_case_view_${ownerCaseSensitive}_$queryCaseSensitive"
            owner.conf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet")
            owner.conf.set(SQLConf.CASE_SENSITIVE.key, "true")
            spark.conf.set(SQLConf.CASE_SENSITIVE.key, "true")
            val dupCaseSchema = StructType(
              Seq(StructField("a", LongType, nullable = true), StructField("A", LongType, true)))
            owner.read.schema(dupCaseSchema).parquet(path).createOrReplaceGlobalTempView(viewName)
            owner.conf.set(SQLConf.CASE_SENSITIVE.key, ownerCaseSensitive.toString)
            try {
              val fileScan = extractFileScan(
                spark.sql(s"SELECT a, A FROM global_temp.$viewName").queryExecution.executedPlan)
              spark.conf.set(SQLConf.CASE_SENSITIVE.key, queryCaseSensitive.toString)
              val transformed = applyScanRule(spark, fileScan)
              assert(transformed.isInstanceOf[CometScanExec] == ownerCaseSensitive)
            } finally {
              spark.catalog.dropGlobalTempView(viewName)
              spark.conf.unset(SQLConf.CASE_SENSITIVE.key)
            }
        }
      }
    }
  }
}
