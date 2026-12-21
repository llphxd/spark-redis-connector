package io.github.sparkredis.connector

import redis.clients.jedis.Jedis
import redis.clients.jedis.params.ScanParams

import scala.collection.JavaConverters._
import scala.collection.mutable.HashSet

object RedisKeyScanner {
  // A logical id can name both a prefixed key and an unprefixed key.
  // Only bypass SCAN when the pattern can be evaluated exactly.
  def lookup(options: RedisOptions, ids: Set[String]): Option[Seq[String]] = {
    options.keys.map(_.filter(k => ids.contains(RedisKeyCodec.toLogicalKey(k, options)))).orElse {
      options.keysPattern.filter { pattern =>
        !pattern.stripSuffix("*").exists("*?[\\".contains(_))
      }.map { pattern =>
        val prefix = pattern.stripSuffix("*")
        ids.iterator.flatMap { id =>
          Iterator(options.keyPrefix + id, id).filter { k =>
            RedisKeyCodec.toLogicalKey(k, options) == id &&
              (if (pattern.endsWith("*")) k.startsWith(prefix) else k == pattern)
          }
        }.toVector.distinct
      }
    }
  }

  def loadKeys(options: RedisOptions): Iterator[String] = {
    options.keys.map(_.iterator).getOrElse(scanKeys(options))
  }

  def deleteKeys(options: RedisOptions): Unit = {
    val batches = loadKeys(options).grouped(options.keysPerPartition)
    if (batches.hasNext) {
      val jedis = RedisConnection.open(options)
      try batches.foreach(batch => jedis.del(batch.toVector: _*))
      finally jedis.close()
    }
  }

  private def scanKeys(options: RedisOptions): Iterator[String] = {
    val pattern = options.keysPattern.getOrElse {
      throw new IllegalArgumentException("Either 'keys' or 'keys.pattern' must be provided.")
    }
    val jedis = RedisConnection.open(options)
    try {
      scanKeys(jedis, pattern, options.scanCount)
    } finally {
      jedis.close()
    }
  }

  private[connector] def scanKeys(jedis: Jedis, pattern: String, scanCount: Int): Iterator[String] = {
    val params = new ScanParams().`match`(pattern).count(scanCount)
    val keys = HashSet.empty[String]
    var cursor = ScanParams.SCAN_POINTER_START
    do {
      val result = jedis.scan(cursor, params)
      keys ++= result.getResult.asScala
      cursor = result.getCursor
    } while (cursor != ScanParams.SCAN_POINTER_START)
    keys.iterator
  }
}
