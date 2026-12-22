package io.github.sparkredis.connector

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.write._
import org.apache.spark.sql.types.StructType
import redis.clients.jedis.{Jedis, Response}
import redis.clients.jedis.exceptions.JedisDataException

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

class RedisWriteBuilder(schema: StructType, options: RedisOptions) extends WriteBuilder with SupportsTruncate {
  private var truncateRequested = false

  override def truncate(): WriteBuilder = {
    truncateRequested = true
    this
  }

  override def build(): Write = new RedisWrite(schema, options, truncateRequested)
}

class RedisWrite(schema: StructType, options: RedisOptions, truncateRequested: Boolean) extends Write {
  override def toBatch: BatchWrite = new RedisBatchWrite(schema, options, truncateRequested)
}

class RedisBatchWrite(schema: StructType, options: RedisOptions, truncateRequested: Boolean) extends BatchWrite {
  override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory = {
    validateSchema()
    if (truncateRequested) {
      RedisKeyScanner.deleteKeys(options)
    }
    RedisDataWriterFactory(schema, options)
  }

  override def commit(messages: Array[WriterCommitMessage]): Unit = {}

  override def abort(messages: Array[WriterCommitMessage]): Unit = {}

  private def validateSchema(): Unit = {
    val columns = schema.fieldNames.toSet
    val valueColumns = options.dataType match {
      case RedisDataType.StringValue | RedisDataType.SetValue | RedisDataType.ListValue =>
        Seq(options.valueColumn)
      case RedisDataType.Hash if columns.contains(options.fieldColumn) =>
        Seq(options.fieldColumn, options.valueColumn)
      case RedisDataType.Hash =>
        require(columns.exists(_ != options.keyColumn), "Wide hash writes need at least one non-key column")
        Seq.empty
      case RedisDataType.SortedSet => Seq(options.memberColumn, options.scoreColumn)
    }
    val required = options.keyColumn +: valueColumns
    val missing = required.filterNot(columns.contains)
    if (missing.nonEmpty) {
      throw new IllegalArgumentException(
        s"Redis ${options.dataType.name} write is missing required columns: ${missing.mkString(", ")}")
    }
    require(required.distinct.size == required.size, "Redis column names must be distinct")
    // Ignore duplicate names only for columns this writer never reads.
    RedisSchemas.requireDistinct(schema.fieldNames.filter(n => valueColumns.isEmpty || required.contains(n)))
    if (valueColumns.isEmpty) schema.fields.foreach(RedisRowCodec.validateScalar)
    else required.foreach(name => RedisRowCodec.validateScalar(schema(name)))
  }
}

final case class RedisDataWriterFactory(schema: StructType, options: RedisOptions) extends DataWriterFactory {
  override def createWriter(partitionId: Int, taskId: Long): DataWriter[InternalRow] = {
    new RedisDataWriter(schema, options)
  }
}

class RedisDataWriter private[connector] (schema: StructType, options: RedisOptions, jedis: Jedis)
    extends DataWriter[InternalRow] {
  // Give each writer its own connection so an incomplete pipeline is never returned to a pool.
  def this(schema: StructType, options: RedisOptions) =
    this(schema, options, RedisConnection.openStandalone(options))

  private val pipeline = jedis.pipelined()
  private val hashFieldMode = schema.fieldNames.contains(options.fieldColumn)
  private lazy val hashFields = schema.fields.zipWithIndex.filterNot(_._1.name == options.keyColumn)
  private val pendingCommands = ArrayBuffer.empty[() => (String, Response[_])]
  private var aborted = false
  // Deduplicate EXPIRE within a pipeline to bound memory by batch size.
  private val expireCollections = options.ttlSeconds > 0 && options.dataType != RedisDataType.StringValue
  private val pendingExpiry = scala.collection.mutable.HashSet.empty[String]

  override def write(record: InternalRow): Unit = {
    val logicalKey = RedisRowCodec.stringAt(record, schema, options.keyColumn)
    val key = RedisKeyCodec.toRedisKey(logicalKey, options)

    options.dataType match {
      case RedisDataType.StringValue =>
        val value = RedisRowCodec.stringAt(record, schema, options.valueColumn)
        if (options.ttlSeconds > 0) {
          enqueue(key, pipeline.setex(key, options.ttlSeconds.toLong, value))
        } else {
          enqueue(key, pipeline.set(key, value))
        }

      case RedisDataType.Hash if hashFieldMode =>
        val field = RedisRowCodec.stringAt(record, schema, options.fieldColumn)
        val value = RedisRowCodec.stringAt(record, schema, options.valueColumn)
        enqueue(key, pipeline.hset(key, field, value))

      case RedisDataType.Hash =>
        val values = hashFields.flatMap { case (field, index) =>
          if (!record.isNullAt(index)) {
            Some(field.name -> RedisRowCodec.fromCatalyst(record, index, field.dataType))
          } else {
            None
          }
        }.toMap
        if (values.nonEmpty) {
          enqueue(key, pipeline.hset(key, values.asJava))
        }

      case RedisDataType.SetValue =>
        val value = RedisRowCodec.stringAt(record, schema, options.valueColumn)
        enqueue(key, pipeline.sadd(key, value))

      case RedisDataType.ListValue =>
        val value = RedisRowCodec.stringAt(record, schema, options.valueColumn)
        options.listWriteCommand match {
          case RedisListWriteCommand.LPush => enqueue(key, pipeline.lpush(key, value))
          case RedisListWriteCommand.RPush => enqueue(key, pipeline.rpush(key, value))
        }

      case RedisDataType.SortedSet =>
        val member = RedisRowCodec.stringAt(record, schema, options.memberColumn)
        val score = RedisRowCodec.stringAt(record, schema, options.scoreColumn).toDouble
        enqueue(key, pipeline.zadd(key, score, member))
    }
    flushIfNeeded()
  }

  override def commit(): WriterCommitMessage = {
    flush()
    RedisWriterCommitMessage
  }

  override def abort(): Unit = {
    pendingExpiry.clear()
    aborted = true
    pendingCommands.clear()
  }

  override def close(): Unit = jedis.close()

  // Delay Jedis calls until flush so abort can discard a whole unsent batch.
  private def enqueue(key: String, command: => Response[_]): Unit = {
    pendingCommands += (() => (key, command))
    if (expireCollections) pendingExpiry += key
  }

  private def flushIfNeeded(): Unit = {
    if (pendingCommands.size + pendingExpiry.size >= options.writePipelineSize) flush()
  }

  private def flush(): Unit = {
    if (aborted || pendingCommands.isEmpty) return
    val writes = pendingCommands.iterator.map(_()).toVector
    pendingCommands.clear()
    pipeline.sync()

    if (!expireCollections) {
      writes.foreach(_._2.get())
      return
    }

    // A failed write (e.g. WRONGTYPE) must not expire the existing key.
    // Finish TTLs for successful writes in the same batch before reporting the error.
    val expirations = ArrayBuffer.empty[Response[_]]
    var failure: Option[JedisDataException] = None
    writes.foreach { case (key, reply) =>
      try {
        reply.get()
        if (pendingExpiry.remove(key)) expirations += pipeline.expire(key, options.ttlSeconds.toLong)
      } catch {
        case e: JedisDataException => if (failure.isEmpty) failure = Some(e)
      }
    }
    pendingExpiry.clear()
    if (expirations.nonEmpty) {
      pipeline.sync()
      expirations.foreach(_.get())
    }
    failure.foreach(throw _)
  }
}

case object RedisWriterCommitMessage extends WriterCommitMessage
