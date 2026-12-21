package io.github.sparkredis.connector

import org.apache.spark.sql.sources.{EqualTo, Filter, In}
import org.apache.spark.sql.types.{IntegerType, StringType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite

class RedisPushdownSuite extends AnyFunSuite {
  private val options = RedisOptions.from(new CaseInsensitiveStringMap(
    java.util.Collections.singletonMap("type", "string"))).copy(keyPrefix = "u:", keysPattern = Some("u:*"))

  test("intersect key predicates, remove nulls and leave unrelated filters to Spark") {
    val builder = new RedisScanBuilder(RedisSchemas.defaultSchema(options), options)
    val eq = EqualTo("key", "a")
    val in = In("key", Array[Any]("a", "a", "b", null))
    val other = EqualTo("value", "v")
    assert(builder.pushFilters(Array(eq, in, other)).toList == List(other))
    assert(builder.pushedFilters().toList == List(eq, in))
    val scan = builder.build().toBatch
    assert(scan.planInputPartitions().toList == List(RedisInputPartition(Seq("u:a"))))
    assert(scan.createReaderFactory().asInstanceOf[RedisPartitionReaderFactory].options.keys.isEmpty)
    builder.pushFilters(Array(eq, EqualTo("key", "b")))
    assert(builder.build().toBatch.planInputPartitions().isEmpty)
  }

  test("respect patterns, prefix collisions and explicit key multiplicity") {
    def lookup(pattern: String, id: String) =
      RedisKeyScanner.lookup(options.copy(keysPattern = Some(pattern)), Set(id)).get.toSet
    assert(lookup("*", "a") == Set("u:a", "a"))
    assert(lookup("*", "u:a") == Set("u:u:a"))
    assert(lookup("u:b*", "a").isEmpty)
    assert(lookup("u:a", "a") == Set("u:a"))
    val explicit = options.copy(keys = Some(Seq("a", "u:b", "a")))
    assert(RedisKeyScanner.lookup(explicit, Set("a")).get == Seq("a", "a"))
  }

  test("complex globs and numeric schemas fall back to Spark filtering") {
    val schema = new StructType().add("key", IntegerType).add("value", StringType)
    val filters = Array[Filter](EqualTo("key", "1"))
    val complex = options.copy(keysPattern = Some("u:[0-9]*"))
    for (builder <- Seq(new RedisScanBuilder(schema, options),
        new RedisScanBuilder(RedisSchemas.defaultSchema(complex), complex))) {
      assert(builder.pushFilters(filters).sameElements(filters))
      assert(builder.pushedFilters().isEmpty)
    }
  }
}
