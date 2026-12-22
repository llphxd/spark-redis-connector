package io.github.sparkredis.connector

import java.util

import org.apache.spark.sql.types.{ArrayType, DoubleType, LongType, StringType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite

class RedisSchemasSuite extends AnyFunSuite {
  test("reject conflicting read roles even with a custom schema") {
    val schema = new org.apache.spark.sql.types.StructType().add("id", StringType)
    for (opts <- Seq(
      options("string").copy(keyColumn = "id", valueColumn = "id"),
      options("hash").copy(keyColumn = "field"),
      options("list").copy(keyColumn = "index"),
      options("list").copy(keyColumn = "values", listReadMode = RedisListReadMode.Array),
      options("zset").copy(memberColumn = "score"))) {
      val input = if (opts.dataType == RedisDataType.Hash) schema.add("field", StringType) else schema
      val error = intercept[IllegalArgumentException](new RedisScanBuilder(input, opts))
      assert(error.getMessage.contains("distinct"))
    }
    intercept[IllegalArgumentException](new RedisScanBuilder(schema.add("id", StringType), options("hash")))
  }

  test("wide hash reads allow a business field when the field role is renamed") {
    val wide = new org.apache.spark.sql.types.StructType().add("key", StringType).add("field", StringType)
    val builder = new RedisScanBuilder(wide, options("hash").copy(fieldColumn = "_field", valueColumn = "key"))
    val factory = builder.build().toBatch.createReaderFactory().asInstanceOf[RedisPartitionReaderFactory]
    assert(!factory.hashFieldMode)
  }

  test("string schema contains key and value") {
    val schema = RedisSchemas.defaultSchema(options("string"))

    assert(schema("key").dataType == StringType)
    assert(schema("value").dataType == StringType)
  }

  test("hash schema defaults to field value rows") {
    val schema = RedisSchemas.defaultSchema(options("hash"))

    assert(schema.fieldNames.toSeq == Seq("key", "field", "value"))
  }

  test("list schema contains index") {
    val schema = RedisSchemas.defaultSchema(options("list"))

    assert(schema("index").dataType == LongType)
  }

  test("list array mode schema contains values array") {
    val raw = new util.HashMap[String, String]()
    raw.put("type", "list")
    raw.put("list.read.mode", "array")

    val schema = RedisSchemas.defaultSchema(RedisOptions.from(new CaseInsensitiveStringMap(raw)))

    assert(schema.fieldNames.toSeq == Seq("key", "values"))
    assert(schema("values").dataType == ArrayType(StringType, containsNull = true))
  }

  test("zset schema contains member and score") {
    val schema = RedisSchemas.defaultSchema(options("zset"))

    assert(schema("member").dataType == StringType)
    assert(schema("score").dataType == DoubleType)
  }

  private def options(dataType: String): RedisOptions = {
    val raw = new util.HashMap[String, String]()
    raw.put("type", dataType)
    RedisOptions.from(new CaseInsensitiveStringMap(raw))
  }
}
