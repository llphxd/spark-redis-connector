package io.github.sparkredis.connector

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.PartitionReader
import org.apache.spark.sql.types.StructType
import redis.clients.jedis.{Jedis, Pipeline, Response}
import redis.clients.jedis.exceptions.JedisDataException

import redis.clients.jedis.params.ScanParams
import redis.clients.jedis.resps.ScanResult

import scala.collection.JavaConverters._
import scala.collection.mutable

class RedisPartitionReader private[connector] (
    schema: StructType, options: RedisOptions, hashFieldMode: Boolean, keys: Seq[String], jedis: Jedis)
    extends PartitionReader[InternalRow] {

  def this(schema: StructType, options: RedisOptions, hashFieldMode: Boolean, keys: Seq[String]) =
    this(schema, options, hashFieldMode, keys, RedisConnection.open(options))

  private val projectedHashFields = schema.fieldNames.filterNot(_ == options.keyColumn)
  private val readsStringValue = schema.fieldNames.contains(options.valueColumn)
  private lazy val rows: Iterator[InternalRow] = options.dataType match {
    case RedisDataType.StringValue if readsStringValue =>
      batched[String](_.get(_)) { (key, value) =>
        Option(value).map(v => row(Map(options.keyColumn -> logical(key), options.valueColumn -> v)))
      }
    case RedisDataType.Hash if hashFieldMode =>
      perKey { (key, id) =>
        scan[java.util.Map.Entry[String, String]](cursor => jedis.hscan(key, cursor, params))(_.getKey).map { e =>
          row(Map(options.keyColumn -> id, options.fieldColumn -> e.getKey, options.valueColumn -> e.getValue))
        }
      }
    case RedisDataType.Hash if projectedHashFields.nonEmpty =>
      batched[java.util.List[String]]((pipe, key) => pipe.hmget(key, projectedHashFields: _*)) { (key, reply) =>
        val values = reply.asScala
        // All-null HMGET replies can mean either a missing key or missing fields.
        if (values.exists(_ != null) || jedis.`type`(key) == options.dataType.name) {
          Some(row(projectedHashFields.iterator.zip(values.iterator).toMap + (options.keyColumn -> logical(key))))
        } else None
      }
    case RedisDataType.StringValue | RedisDataType.Hash => keysOfType()
    case RedisDataType.ListValue if options.listReadMode == RedisListReadMode.Array &&
        !schema.fieldNames.contains("values") => keysOfType()
    case RedisDataType.SetValue =>
      perKey { (key, id) =>
        scan[String](cursor => jedis.sscan(key, cursor, params))(identity).map { value =>
          row(Map(options.keyColumn -> id, options.valueColumn -> value))
        }
      }
    case RedisDataType.ListValue => perKey(readList)
    case RedisDataType.SortedSet =>
      perKey { (key, id) =>
        ranges((start, end) => jedis.zrangeWithScores(key, start, end)).map { tuple =>
          row(Map(options.keyColumn -> id, options.memberColumn -> tuple.getElement,
            options.scoreColumn -> tuple.getScore))
        }
      }
  }
  private var current: InternalRow = _

  override def next(): Boolean = {
    if (rows.hasNext) {
      current = rows.next()
      true
    } else {
      false
    }
  }

  override def get(): InternalRow = current

  override def close(): Unit = jedis.close()

  private def logical(key: String): String = RedisKeyCodec.toLogicalKey(key, options)

  private def keysOfType(): Iterator[InternalRow] =
    batched[String](_.`type`(_)) { (key, kind) =>
      if (kind == options.dataType.name) Some(row(Map(options.keyColumn -> logical(key)))) else None
    }

  private def batched[A](send: (Pipeline, String) => Response[A])(
      decode: (String, A) => Option[InternalRow]): Iterator[InternalRow] = {
    keys.iterator.grouped(options.readPipelineSize).flatMap { batch =>
      val pipe = jedis.pipelined()
      val replies = batch.map(key => send(pipe, key))
      pipe.sync()
      batch.iterator.zip(replies.iterator).flatMap { case (key, reply) =>
        try decode(key, reply.get())
        catch { case e: JedisDataException if isWrongType(e) => None }
      }
    }
  }

  private def perKey(read: (String, String) => Iterator[InternalRow]): Iterator[InternalRow] = {
    keys.iterator.flatMap(key => read(key, logical(key)))
  }

  private val pageSize = options.collectionPageSize
  private lazy val params = new ScanParams().count(pageSize)

  private def pages[C, A](first: C)(fetch: C => (Option[C], java.util.List[A])): Iterator[A] = {
    var next = Option(first)
    Iterator.continually(next).takeWhile(_.isDefined).flatMap { cursor =>
      try {
        val (following, values) = fetch(cursor.get)
        next = following
        values.asScala.iterator
      } catch {
        case e: JedisDataException if isWrongType(e) =>
          next = None
          Iterator.empty
      }
    }
  }

  private def ranges[A](fetch: (Long, Long) => java.util.List[A]): Iterator[A] = {
    pages(0L) { start =>
      val values = fetch(start, start + pageSize - 1)
      val next = if (values.size == pageSize) Some(start + pageSize) else None
      (next, values)
    }
  }

  private def scan[A](fetch: String => ScanResult[A])(id: A => String): Iterator[A] = {
    val seen = mutable.HashSet.empty[String]
    pages("0") { cursor =>
      val result = fetch(cursor)
      (Some(result.getCursor).filterNot(_ == "0"), result.getResult)
    }.filter(value => seen.add(id(value)))
  }

  private def readList(key: String, logicalKey: String): Iterator[InternalRow] = {
    val values = ranges((start, end) => jedis.lrange(key, start, end))
    options.listReadMode match {
      case RedisListReadMode.Explode =>
        var index = -1L
        values.map { value =>
          index += 1
          row(Map(options.keyColumn -> logicalKey, "index" -> index, options.valueColumn -> value))
        }
      case RedisListReadMode.Array if values.hasNext =>
        Iterator(row(Map(options.keyColumn -> logicalKey, "values" -> values.toVector)))
      case RedisListReadMode.Array => Iterator.empty
    }
  }

  private def row(valuesByColumn: Map[String, Any]): InternalRow = {
    RedisRowCodec.row(schema.fields.map { field =>
      valuesByColumn.getOrElse(field.name, null)
    }, schema)
  }

  private def isWrongType(error: JedisDataException): Boolean = {
    Option(error.getMessage).exists(_.contains("WRONGTYPE"))
  }
}
