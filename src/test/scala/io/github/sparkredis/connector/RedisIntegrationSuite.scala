package io.github.sparkredis.connector

import java.util.UUID

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class RedisIntegrationSuite extends AnyFunSuite {
  sys.env.get("REDIS_TEST_PORT").foreach { port =>
    test("Spark SQL and DataFrame round trips against standalone Redis") {
      val spark = SparkSession.builder().master("local[2]").appName("redis-test")
        .config("spark.ui.enabled", "false").getOrCreate()
      val prefix = s"test:${UUID.randomUUID()}:"
      def options(kind: String) = Map("host" -> "127.0.0.1", "port" -> port, "type" -> kind,
        "key.prefix" -> s"$prefix$kind:", "keys.pattern" -> s"$prefix$kind:*", "ttl" -> "120")
      try {
        for (kind <- Seq("string", "hash", "set", "list", "zset")) {
          val columns = kind match {
            case "hash" => "'f' AS field, 'v' AS value"
            case "zset" => "'v' AS member, CAST(1 AS DOUBLE) AS score"
            case _ => "'v' AS value"
          }
          val input = spark.sql(s"SELECT 'k' AS key, $columns")
          input.write.format("redis").options(options(kind)).mode("append").save()
          val result = spark.read.format("redis").options(options(kind)).load()
          assert(result.select("key", input.columns.tail.toIndexedSeq: _*).collect().sameElements(input.collect()), kind)
          assert(result.count() == 1, kind)
        }

        val wide = spark.sql(
          "SELECT CAST(id AS STRING) AS key, CAST(id + 0.20 AS DECIMAL(9,2)) AS amount FROM range(5)")
        wide.write.format("redis").options(options("hash")).mode("overwrite").save()
        val result = spark.read.format("redis").options(options("hash")).option("read.pipeline.size", "2").schema(wide.schema).load()
        assert(result.orderBy("key").collect().sameElements(wide.orderBy("key").collect()))
        val jedis = new redis.clients.jedis.Jedis("127.0.0.1", port.toInt)
        try {
          assert(jedis.ttl(s"${prefix}hash:0") > 0)
          def scans = "cmdstat_scan:calls=([0-9]+)".r.findFirstMatchIn(jedis.info("commandstats")).map(_.group(1))
          val before = scans
          assert(result.where("key = '2'").count() == 1)
          assert(result.where("key IN ('1', '3', 'missing')").count() == 2)
          assert(scans == before, "key filters should not issue SCAN")

          val members = (0 until 2048).map(_.toString).toArray
          for (kind <- Seq("set", "hash", "list", "zset")) {
            val key = s"$prefix$kind:large"
            val pipe = jedis.pipelined()
            members.foreach { member =>
              kind match {
                case "set" => pipe.sadd(key, member)
                case "hash" => pipe.hset(key, member, member)
                case "list" => pipe.rpush(key, member)
                case "zset" => pipe.zadd(key, member.toDouble, member)
              }
            }
            pipe.expire(key, 120L)
            pipe.sync()
            val rows = spark.read.format("redis").options(options(kind))
              .option("keys", key).option("read.collection.page.size", "31").load().collect()
            val column = if (kind == "zset") "member" else "value"
            assert(rows.map(_.getAs[String](column)).sorted.sameElements(members.sorted), kind)
            if (kind == "list") {
              assert(rows.forall(r => r.getAs[Long]("index").toString == r.getAs[String]("value")))
            }
          }
        } finally jedis.close()
      } finally spark.stop()
    }
  }
}
