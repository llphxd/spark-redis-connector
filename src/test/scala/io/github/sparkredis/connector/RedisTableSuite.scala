package io.github.sparkredis.connector

import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

class RedisTableSuite extends AnyFunSuite {
  private def properties(options: (String, String)*): Map[String, String] =
    new RedisDataSource().getTable(null, Array.empty, options.toMap.asJava).properties().asScala.toMap

  private val namespace = "openlineage.dataset.namespace"
  private val name = "openlineage.dataset.name"

  test("publish only the Redis endpoint, logical database and configured pattern") {
    val result = properties("host" -> "cache", "port" -> "6380", "database" -> "3",
      "keys.pattern" -> "user:active:*", "key.prefix" -> "user:",
      "user" -> "reader", "password" -> "secret", "ssl.truststore.password" -> "secret")
    assert(result == Map(namespace -> "redis://cache:6380/3", name -> "user:active:*"))
  }

  test("prefix-only writes and matching reads identify the same dataset") {
    val write = properties("key.prefix" -> "user:")
    assert(write == Map(namespace -> "redis://localhost:6379/0", name -> "user:*"))
    assert(write == properties("keys.pattern" -> "user:*"))
  }

  test("explicit keys suppress the pattern and never expose individual keys") {
    val keys = Seq("keys" -> "user:1,user:2", "keys.pattern" -> "ignored:*")
    assert(properties(keys: _*).isEmpty)
    assert(properties((keys :+ ("key.prefix" -> "user:")): _*)(name) == "user:*")
    assert(properties().isEmpty)
  }

  test("bracket IPv6 hosts exactly once") {
    for (host <- Seq("::1", "[::1]")) {
      assert(properties("host" -> host, "keys.pattern" -> "*")(namespace) == "redis://[::1]:6379/0")
    }
  }
}
