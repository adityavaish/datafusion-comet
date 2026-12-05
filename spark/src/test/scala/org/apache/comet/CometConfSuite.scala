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

package org.apache.comet

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._

import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.internal.SQLConf

object OperatorIncompatEnvProbe {
  def main(args: Array[String]): Unit = {
    // Unset SQLConf should inherit the env-var defaults on both registered operators.
    val unsetConf = new SQLConf
    require(
      CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.get(unsetConf),
      "Expected DataWritingCommandExec ConfigEntry default to be true from env var")
    require(
      CometConf.isOperatorAllowIncompat("DataWritingCommandExec", unsetConf),
      "Expected isOperatorAllowIncompat(DataWritingCommandExec) to honor env var")
    require(
      CometConf.COMET_OPERATOR_WRITE_FILES_ALLOW_INCOMPAT.get(unsetConf),
      "Expected WriteFilesExec ConfigEntry default to be true from env var")
    require(
      CometConf.isOperatorAllowIncompat("WriteFilesExec", unsetConf),
      "Expected isOperatorAllowIncompat(WriteFilesExec) to honor env var")

    // Explicit SQLConf values must override the env-var defaults.
    val overrideFalseConf = new SQLConf
    overrideFalseConf.setConfString(
      CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key,
      "false")
    overrideFalseConf.setConfString(
      CometConf.COMET_OPERATOR_WRITE_FILES_ALLOW_INCOMPAT.key,
      "false")
    require(
      !CometConf.isOperatorAllowIncompat("DataWritingCommandExec", overrideFalseConf),
      "Expected explicit SQLConf=false to override DataWritingCommandExec env var")
    require(
      !CometConf.isOperatorAllowIncompat("WriteFilesExec", overrideFalseConf),
      "Expected explicit SQLConf=false to override WriteFilesExec env var")

    val overrideTrueConf = new SQLConf
    overrideTrueConf.setConfString(
      CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key,
      "true")
    overrideTrueConf.setConfString(
      CometConf.COMET_OPERATOR_WRITE_FILES_ALLOW_INCOMPAT.key,
      "true")
    require(
      CometConf.isOperatorAllowIncompat("DataWritingCommandExec", overrideTrueConf),
      "Expected explicit SQLConf=true to remain true for DataWritingCommandExec")
    require(
      CometConf.isOperatorAllowIncompat("WriteFilesExec", overrideTrueConf),
      "Expected explicit SQLConf=true to remain true for WriteFilesExec")

    // Unregistered operators continue to default to false and honor SQLConf.
    require(
      !CometConf.isOperatorAllowIncompat("UnregisteredOperatorExec", unsetConf),
      "Expected unregistered operator to default to false")
    val unregisteredConf = new SQLConf
    unregisteredConf.setConfString(
      CometConf.getOperatorAllowIncompatConfigKey("UnregisteredOperatorExec"),
      "true")
    require(
      CometConf.isOperatorAllowIncompat("UnregisteredOperatorExec", unregisteredConf),
      "Expected unregistered operator to honor explicit SQLConf=true")
  }
}

class CometConfSuite extends AnyFunSuite {

  test("primary key wins over alternative when both are set") {
    val entry = CometConf
      .conf("spark.comet.testing.alias.primaryWins")
      .withAlternative("spark.comet.testing.alias.primaryWins.old")
      .category("testing")
      .booleanConf
      .createWithDefault(false)

    val conf = new SQLConf
    conf.setConfString(entry.key, "true")
    conf.setConfString(entry.alternatives.head, "false")

    assert(entry.get(conf))
  }

  test("alternative is read when primary key is unset, with expected value") {
    val entry = CometConf
      .conf("spark.comet.testing.alias.readsAlternative")
      .withAlternative("spark.comet.testing.alias.readsAlternative.old")
      .category("testing")
      .intConf
      .createWithDefault(0)

    val conf = new SQLConf
    conf.setConfString(entry.alternatives.head, "42")

    assert(entry.get(conf) == 42)
  }

  test("default is returned when neither primary nor alternative is set") {
    val entry = CometConf
      .conf("spark.comet.testing.alias.defaultOnly")
      .withAlternative("spark.comet.testing.alias.defaultOnly.old")
      .category("testing")
      .booleanConf
      .createWithDefault(true)

    val conf = new SQLConf
    assert(entry.get(conf))
  }

  test("multiple alternatives are checked in the order provided") {
    val entry = CometConf
      .conf("spark.comet.testing.alias.multi")
      .withAlternative(
        "spark.comet.testing.alias.multi.older",
        "spark.comet.testing.alias.multi.oldest")
      .category("testing")
      .intConf
      .createWithDefault(0)

    val conf = new SQLConf
    conf.setConfString(entry.alternatives.head, "1")
    conf.setConfString(entry.alternatives(1), "2")

    // First alternative wins, not the second.
    assert(entry.get(conf) == 1)
  }

  test("OptionalConfigEntry reads through an alternative") {
    val entry = CometConf
      .conf("spark.comet.testing.alias.optional")
      .withAlternative("spark.comet.testing.alias.optional.old")
      .category("testing")
      .stringConf
      .createOptional

    val conf = new SQLConf
    assert(entry.get(conf).isEmpty)

    conf.setConfString(entry.alternatives.head, "hello")
    assert(entry.get(conf).contains("hello"))
  }

  test("value from an alternative goes through the type converter") {
    val entry = CometConf
      .conf("spark.comet.testing.alias.typed")
      .withAlternative("spark.comet.testing.alias.typed.old")
      .category("testing")
      .booleanConf
      .createWithDefault(false)

    val conf = new SQLConf
    conf.setConfString(entry.alternatives.head, "TRUE")

    // The boolean converter accepts case-insensitive "TRUE"/"FALSE"; if the alternative
    // were returned raw, this assertion would fail.
    assert(entry.get(conf))
  }

  test("COMET_FORCE_SHJ reads the deprecated replaceSortMergeJoin key as an alias") {
    val conf = new SQLConf
    conf.setConfString(s"${CometConf.COMET_EXEC_CONFIG_PREFIX}.replaceSortMergeJoin", "true")

    assert(CometConf.COMET_FORCE_SHJ.get(conf))
  }

  test("COMET_SHUFFLE_ENABLED reads the deprecated exec.shuffle.enabled key as an alias") {
    val conf = new SQLConf
    conf.setConfString(s"${CometConf.COMET_EXEC_CONFIG_PREFIX}.shuffle.enabled", "false")

    assert(!CometConf.COMET_SHUFFLE_ENABLED.get(conf))
  }

  test("COMET_SHUFFLE_JVM_SPILL_THRESHOLD reads the deprecated dots-in-segment key") {
    val conf = new SQLConf
    conf.setConfString("spark.comet.columnar.shuffle.spill.threshold", "12345")

    assert(CometConf.COMET_SHUFFLE_JVM_SPILL_THRESHOLD.get(conf) == 12345)
  }

  test("COMET_SHUFFLE_JVM_PREFER_DICTIONARY_RATIO reads the deprecated top-level key") {
    val conf = new SQLConf
    conf.setConfString("spark.comet.shuffle.preferDictionary.ratio", "3.5")

    assert(CometConf.COMET_SHUFFLE_JVM_PREFER_DICTIONARY_RATIO.get(conf) == 3.5)
  }

  test("COMET_EXPLAIN_CODEGEN_ENABLED reads deprecated explainCodegen.enabled as an alias") {
    val conf = new SQLConf
    conf.setConfString("spark.comet.explainCodegen.enabled", "true")

    assert(CometConf.COMET_EXPLAIN_CODEGEN_ENABLED.get(conf))
  }

  test("COMET_EXPLAIN_FALLBACK_ENABLED reads deprecated explainFallback.enabled as an alias") {
    val conf = new SQLConf
    conf.setConfString("spark.comet.explainFallback.enabled", "true")

    assert(CometConf.COMET_EXPLAIN_FALLBACK_ENABLED.get(conf))
  }

  test("native write flags share the spark.comet.write namespace") {
    Seq(
      CometConf.COMET_NATIVE_PARQUET_WRITE_ENABLED,
      CometConf.COMET_ICEBERG_WRITE_SPLIT_OPERATOR_ENABLED,
      CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED).foreach { entry =>
      assert(entry.key.startsWith("spark.comet.write."), entry.key)
    }
  }

  test("remote shuffle frame and admission limits have bounded defaults") {
    val conf = new SQLConf

    assert(CometConf.COMET_SHUFFLE_RSS_MAX_FRAME_BYTES.get(conf) == 64L * 1024 * 1024)
    assert(CometConf.COMET_SHUFFLE_RSS_MAX_IN_FLIGHT_BYTES.get(conf) == 512L * 1024 * 1024)
  }

  test("remote shuffle frame limit rejects incomplete frames and oversized JVM requests") {
    val conf = new SQLConf
    val entry = CometConf.COMET_SHUFFLE_RSS_MAX_FRAME_BYTES

    conf.setConfString(entry.key, "19b")
    assertThrows[IllegalArgumentException](entry.get(conf))

    conf.setConfString(entry.key, s"${Int.MaxValue - 15}b")
    assertThrows[IllegalArgumentException](entry.get(conf))

    conf.setConfString(entry.key, "20b")
    assert(entry.get(conf) == 20)
  }

  test("remote shuffle admission limit reserves complete native, JNI, and client frames") {
    val conf = new SQLConf
    val entry = CometConf.COMET_SHUFFLE_RSS_MAX_IN_FLIGHT_BYTES

    conf.setConfString(entry.key, "75b")
    assertThrows[IllegalArgumentException](entry.get(conf))

    conf.setConfString(entry.key, s"${Int.MaxValue.toLong + 1}b")
    assertThrows[IllegalArgumentException](entry.get(conf))

    conf.setConfString(entry.key, "76b")
    assert(entry.get(conf) == 76)
  }

  test("JVM shuffle batch size must be positive") {
    val conf = new SQLConf
    val entry = CometConf.COMET_SHUFFLE_JVM_BATCH_SIZE

    // A batch size of 0 never advances the native loop that writes sorted spill files.
    Seq("0", "-1").foreach { v =>
      conf.setConfString(entry.key, v)
      assertThrows[IllegalArgumentException](entry.get(conf))
    }

    conf.setConfString(entry.key, "1")
    assert(entry.get(conf) == 1)
  }

  test("CometConf initializes when spark.comet.batchSize is below the JVM shuffle batch size") {
    // Defines its own copy of every org.apache.comet class, so that loading CometConf through it
    // runs CometConf's initializer again. Everything else comes from the parent.
    val loader = new ClassLoader(getClass.getClassLoader) {
      override def loadClass(name: String, resolve: Boolean): Class[_] = {
        if (!name.startsWith("org.apache.comet.")) {
          super.loadClass(name, resolve)
        } else {
          getClassLoadingLock(name).synchronized {
            Option(findLoadedClass(name)).getOrElse {
              val in = getParent.getResourceAsStream(name.replace('.', '/') + ".class")
              if (in == null) throw new ClassNotFoundException(name)
              val bytes =
                try in.readAllBytes()
                finally in.close()
              defineClass(name, bytes, 0, bytes.length)
            }
          }
        }
      }
    }

    // An executor first loads CometConf inside a task, where SQLConf.get holds the session's
    // confs. The initializer must not depend on them.
    val conf = new SQLConf
    conf.setConfString(CometConf.COMET_BATCH_SIZE.key, "4096")
    val cometConfClass =
      try {
        SQLConf.withExistingConf(conf) {
          // scalastyle:off classforname
          Class.forName(CometConf.getClass.getName, true, loader)
          // scalastyle:on classforname
        }
      } catch {
        // ScalaTest aborts the whole run on this error, so report it as a failure instead.
        case e: ExceptionInInitializerError => fail("CometConf failed to initialize", e.getCause)
      }
    assert(cometConfClass ne CometConf.getClass)
  }

  test("JVM shuffle batch size is capped at spark.comet.batchSize where it is read") {
    val conf = new SQLConf
    val entry = CometConf.COMET_SHUFFLE_JVM_BATCH_SIZE
    conf.setConfString(CometConf.COMET_BATCH_SIZE.key, "4096")

    // The JVM shuffle writers read the conf that is current on the task thread. The default is
    // capped there, while the entry itself keeps it.
    SQLConf.withExistingConf(conf) {
      assert(entry.get() == 8192)
      assert(CometConf.jvmShuffleBatchSize() == 4096)
    }

    // A larger value set explicitly is capped too, and a smaller one is used as it is.
    conf.setConfString(entry.key, "16384")
    assert(CometConf.jvmShuffleBatchSize(conf) == 4096)
    conf.setConfString(entry.key, "1024")
    assert(CometConf.jvmShuffleBatchSize(conf) == 1024)
  }

  test("memory pool type is accepted in any case and lowercased") {
    val conf = new SQLConf
    val entry = CometConf.COMET_OFFHEAP_MEMORY_POOL_TYPE

    conf.setConfString(entry.key, "Greedy_Unified")
    assert(entry.get(conf) == "greedy_unified")

    conf.setConfString(entry.key, "FAIR_UNIFIED")
    assert(entry.get(conf) == "fair_unified")

    conf.setConfString(entry.key, "fair")
    val e = intercept[IllegalArgumentException](entry.get(conf))
    assert(e.getMessage.contains("fair_unified, greedy_unified"))
  }

  test(
    "COMET_EXPLAIN_FALLBACK_LOG_ENABLED reads deprecated logFallbackReasons.enabled as alias") {
    val conf = new SQLConf
    conf.setConfString("spark.comet.logFallbackReasons.enabled", "true")

    assert(CometConf.COMET_EXPLAIN_FALLBACK_LOG_ENABLED.get(conf))
  }

  test("isOperatorAllowIncompat honors env-var defaults and lets SQLConf override them") {
    val javaBin = new File(System.getProperty("java.home"), "bin/java").getAbsolutePath
    val tmpDir = Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir")))
    val argFile = Files.createTempFile(tmpDir, "comet-conf-cp", ".args")
    val output = Files.createTempFile(tmpDir, "comet-conf-env-probe", ".log").toFile
    try {
      // Pass the classpath via a Java @argfile so long classpaths never hit OS command limits.
      val cp = System.getProperty("java.class.path").replace("\\", "\\\\").replace("\"", "\\\"")
      Files.write(argFile, s"""-cp "$cp"""".getBytes(StandardCharsets.UTF_8))
      val cmd = Seq(
        javaBin,
        s"@${argFile.toAbsolutePath}",
        OperatorIncompatEnvProbe.getClass.getName.stripSuffix("$"))
      val pb = new ProcessBuilder(cmd.asJava).redirectErrorStream(true).redirectOutput(output)
      pb.environment()
        .put("SPARK_COMET_OPERATOR_DATAWRITINGCOMMANDEXEC_ALLOWINCOMPATIBLE", "true")
      pb.environment().put("SPARK_COMET_OPERATOR_WRITEFILESEXEC_ALLOWINCOMPATIBLE", "true")
      val process = pb.start()
      val exited = process.waitFor(60, TimeUnit.SECONDS)
      if (!exited) {
        process.destroyForcibly().waitFor()
      }
      val log = new String(Files.readAllBytes(output.toPath), StandardCharsets.UTF_8)
      assert(exited, s"Child JVM timed out:\n$log")
      assert(process.exitValue() == 0, s"Child JVM exited with ${process.exitValue()}:\n$log")
    } finally {
      Files.deleteIfExists(argFile)
      output.delete()
    }
  }

  test("isOperatorAllowIncompat handles alternatives and unregistered operators") {
    val conf = new SQLConf
    assert(!CometConf.isOperatorAllowIncompat("UnregisteredOperatorExec", conf))

    conf.setConfString(
      CometConf.getOperatorAllowIncompatConfigKey("UnregisteredOperatorExec"),
      "true")
    assert(CometConf.isOperatorAllowIncompat("UnregisteredOperatorExec", conf))

    val altConf = new SQLConf
    altConf.setConfString(
      CometConf.COMET_OPERATOR_DATA_WRITING_COMMAND_ALLOW_INCOMPAT.key,
      "true")
    assert(CometConf.isOperatorAllowIncompat("WriteFilesExec", altConf))

    altConf.setConfString(CometConf.COMET_OPERATOR_WRITE_FILES_ALLOW_INCOMPAT.key, "false")
    assert(!CometConf.isOperatorAllowIncompat("WriteFilesExec", altConf))
  }
}
