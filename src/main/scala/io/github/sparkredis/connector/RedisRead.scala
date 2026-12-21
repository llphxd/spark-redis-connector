package io.github.sparkredis.connector

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.sources.{EqualTo, Filter, In}
import org.apache.spark.sql.types._

class RedisScanBuilder(schema: StructType, options: RedisOptions)
    extends ScanBuilder
    with SupportsPushDownRequiredColumns
    with SupportsPushDownFilters {
  schema.fields.foreach { field =>
    (options.dataType, field.name) match {
      case (RedisDataType.ListValue, "values") if options.listReadMode == RedisListReadMode.Array =>
        field.dataType match {
          case ArrayType(StringType, _) =>
          case _ => throw new IllegalArgumentException("values must be ARRAY<STRING>")
        }
      case (RedisDataType.ListValue, "index") if options.listReadMode == RedisListReadMode.Explode =>
        require(field.dataType == LongType, "index must be BIGINT")
      case (RedisDataType.SortedSet, options.scoreColumn) =>
        require(field.dataType == DoubleType, "score must be DOUBLE")
      case _ => RedisRowCodec.validateScalar(field)
    }
  }

  private var requiredSchema: StructType = schema

  // Whether hash keys are read in field/value "explode" mode. This MUST be decided from the full
  // table schema, not from the (possibly pruned) required schema. Otherwise a query that prunes the
  // field column (e.g. `SELECT key, value` or `SELECT count(*)`) would silently flip to wide-hash
  // mode and return wrong data.
  private val hashFieldMode: Boolean = schema.fieldNames.contains(options.fieldColumn)

  override def pruneColumns(requiredSchema: StructType): Unit = {
    this.requiredSchema = requiredSchema
  }

  private var accepted = Array.empty[Filter]
  private var selected = options.keys

  override def pushedFilters(): Array[Filter] = accepted

  override def pushFilters(filters: Array[Filter]): Array[Filter] = {
    val key = options.keyColumn
    val binaryKey = schema.fields.exists(f => f.name == key && f.dataType == StringType)
    val candidates = filters.flatMap {
      case f @ EqualTo(`key`, value: String) => Some(f -> Set(value))
      case f @ In(`key`, values) if values.forall(v => v == null || v.isInstanceOf[String]) =>
        Some(f -> values.collect { case v: String => v }.toSet)
      case _ => None
    }
    selected = options.keys
    accepted = Array.empty
    if (binaryKey && candidates.nonEmpty) {
      val ids = candidates.map(_._2).reduce(_ intersect _)
      RedisKeyScanner.lookup(options, ids).foreach { keys =>
        selected = Some(keys)
        accepted = candidates.map(_._1)
      }
    }
    filters.filterNot(accepted.contains)
  }

  override def build(): Scan = new RedisScan(requiredSchema, options.copy(keys = selected), hashFieldMode)
}

class RedisScan(schema: StructType, options: RedisOptions, hashFieldMode: Boolean) extends Scan with Batch {
  override def readSchema(): StructType = schema

  override def toBatch: Batch = this

  override def planInputPartitions(): Array[InputPartition] = {
    RedisKeyScanner.loadKeys(options).grouped(options.keysPerPartition)
      .map(group => RedisInputPartition(group.toVector)).toArray
  }

  override def createReaderFactory(): PartitionReaderFactory = {
    RedisPartitionReaderFactory(schema, options.copy(keys = None), hashFieldMode)
  }
}

final case class RedisInputPartition(keys: Seq[String]) extends InputPartition

final case class RedisPartitionReaderFactory(schema: StructType, options: RedisOptions, hashFieldMode: Boolean)
    extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    new RedisPartitionReader(schema, options, hashFieldMode, partition.asInstanceOf[RedisInputPartition].keys)
  }
}
