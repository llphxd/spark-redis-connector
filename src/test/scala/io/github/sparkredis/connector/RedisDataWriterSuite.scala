package io.github.sparkredis.connector

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.net.Socket
import java.nio.charset.StandardCharsets.UTF_8
import java.util

import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite
import redis.clients.jedis.Jedis
import redis.clients.jedis.exceptions.JedisDataException

class RedisDataWriterSuite extends AnyFunSuite {
  test("expire only successful keys once in a mixed batch before reporting WRONGTYPE") {
    val socket = new RedisTestSocket("-WRONGTYPE incompatible key\r\n:1\r\n:0\r\n:1\r\n")
    val options = stringOptions.copy(dataType = RedisDataType.SetValue, ttlSeconds = 60)
    val writer = new RedisDataWriter(stringSchema, options, new Jedis(() => socket))
    try {
      writer.write(stringRow("invalid"))
      writer.write(stringRow("valid"))
      writer.write(stringRow("valid"))
      val error = intercept[JedisDataException](writer.commit())
      assert(error.getMessage.startsWith("WRONGTYPE"))
      val commands = socket.sent.toUpperCase(java.util.Locale.ROOT)
      assert(commands.split("EXPIRE").length == 2)
      assert(commands.substring(commands.indexOf("EXPIRE")).contains("\r\nVALID\r\n"))
    } finally writer.close()
  }

  test("report errors from the expiry pipeline") {
    val socket = new RedisTestSocket(":1\r\n-NOPERM expire denied\r\n")
    val options = stringOptions.copy(dataType = RedisDataType.SetValue, ttlSeconds = 60)
    val writer = new RedisDataWriter(stringSchema, options, new Jedis(() => socket))
    try {
      writer.write(stringRow("k"))
      assert(intercept[JedisDataException](writer.commit()).getMessage.startsWith("NOPERM"))
    } finally writer.close()
  }

  test("null keys cannot become the literal Redis key null") {
    val socket = new RedisTestSocket("")
    withWriter(1, socket) { writer =>
      intercept[IllegalArgumentException](writer.write(stringRow(null)))
    }
    assert(socket.sent.isEmpty)
  }

  test("an empty wide hash row does not consume the first EXPIRE") {
    val schema = new org.apache.spark.sql.types.StructType().add("key", "string").add("name", "string")
    val socket = new RedisTestSocket(":1\r\n:1\r\n")
    val options = stringOptions.copy(dataType = RedisDataType.Hash, ttlSeconds = 60)
    val writer = new RedisDataWriter(schema, options, new Jedis(() => socket))
    try {
      writer.write(RedisRowCodec.row(Seq("k", null), schema))
      writer.write(RedisRowCodec.row(Seq("k", "v"), schema))
      writer.commit()
      val commands = socket.sent.toUpperCase(java.util.Locale.ROOT)
      assert(commands.contains("HSET") && commands.indexOf("HSET") < commands.indexOf("EXPIRE"))
    } finally writer.close()
  }

  test("a later pipeline refreshes TTL for a repeated key") {
    val socket = new RedisTestSocket(":1\r\n" * 4)
    val options = stringOptions.copy(dataType = RedisDataType.SetValue, ttlSeconds = 60, writePipelineSize = 2)
    val writer = new RedisDataWriter(stringSchema, options, new Jedis(() => socket))
    try {
      writer.write(stringRow("k"))
      writer.write(stringRow("k"))
      writer.commit()
      assert("(?i)expire".r.findAllIn(socket.sent).size == 2)
    } finally writer.close()
  }

  test("write fails when a full pipeline contains a Redis error") {
    val socket = new RedisTestSocket("+OK\r\n-NOPERM command denied\r\n")
    withWriter(pipelineSize = 2, socket) { writer =>
      writer.write(stringRow("allowed"))
      val error = intercept[JedisDataException](writer.write(stringRow("denied")))
      assert(error.getMessage.startsWith("NOPERM"))
    }
  }

  test("commit fails when the remaining pipeline contains a Redis error") {
    val socket = new RedisTestSocket("-WRONGTYPE incompatible Redis type\r\n")
    withWriter(pipelineSize = 2, socket) { writer =>
      writer.write(stringRow("key"))
      val error = intercept[JedisDataException](writer.commit())
      assert(error.getMessage.startsWith("WRONGTYPE"))
    }
  }

  test("abort discards the remainder of a pipeline after a successful flush") {
    val socket = new RedisTestSocket("+OK\r\n+OK\r\n")
    withWriter(pipelineSize = 2, socket) { writer =>
      writer.write(stringRow("first-key"))
      writer.write(stringRow("second-key"))
      writer.write(stringRow("aborted-key"))
      assert(socket.sent.contains("first-key"))
      assert(socket.sent.contains("second-key"))
    }
    assert(!socket.sent.contains("aborted-key"))
  }

  private val stringOptions = RedisOptions.from(
    new CaseInsensitiveStringMap(util.Collections.singletonMap("type", "string")))
  private val stringSchema = RedisSchemas.defaultSchema(stringOptions)

  private def stringRow(key: String) = RedisRowCodec.row(Seq(key, "value"), stringSchema)

  private def withWriter(pipelineSize: Int, socket: RedisTestSocket)(test: RedisDataWriter => Unit): Unit = {
    val writer = new RedisDataWriter(
      stringSchema, stringOptions.copy(writePipelineSize = pipelineSize), new Jedis(() => socket))
    try test(writer)
    finally {
      writer.abort()
      writer.close()
    }
  }
}

private class RedisTestSocket(replies: String) extends Socket {
  private val input = new ByteArrayInputStream(replies.getBytes(UTF_8))
  private val output = new ByteArrayOutputStream()
  private var closed = false

  def sent: String = new String(output.toByteArray, UTF_8)

  override def isBound: Boolean = true
  override def isConnected: Boolean = true
  override def isClosed: Boolean = closed
  override def getSoTimeout: Int = 0
  override def getInputStream: ByteArrayInputStream = input
  override def getOutputStream: ByteArrayOutputStream = output
  override def close(): Unit = { closed = true }
}
