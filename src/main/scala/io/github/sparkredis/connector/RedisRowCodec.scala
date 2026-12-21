package io.github.sparkredis.connector

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

object RedisRowCodec {
  def validateScalar(field: StructField): Unit = field.dataType match {
    case StringType | IntegerType | LongType | DoubleType | FloatType | BooleanType |
         ShortType | ByteType | _: DecimalType =>
    case other => throw new IllegalArgumentException(s"Unsupported Redis type for column '${field.name}': $other")
  }

  def row(values: Seq[Any], schema: StructType): InternalRow = {
    new GenericInternalRow(values.zip(schema.fields).map {
      case (null, _) => null
      case (value: UTF8String, _) => value
      case (value: Seq[_], field) => toCatalystArray(value, field.dataType)
      case (value: String, field) => toCatalyst(value, field.dataType)
      case (value, _) => value
    }.toArray)
  }

  def fromCatalyst(row: InternalRow, ordinal: Int, dataType: DataType): String = {
    dataType match {
      case StringType => row.getUTF8String(ordinal).toString
      case IntegerType => row.getInt(ordinal).toString
      case LongType => row.getLong(ordinal).toString
      case DoubleType => row.getDouble(ordinal).toString
      case FloatType => row.getFloat(ordinal).toString
      case BooleanType => row.getBoolean(ordinal).toString
      case ShortType => row.getShort(ordinal).toString
      case ByteType => row.getByte(ordinal).toString
      case d: DecimalType => row.getDecimal(ordinal, d.precision, d.scale).toJavaBigDecimal.toPlainString
      case _ => throw new IllegalArgumentException(s"Unsupported Redis column type: $dataType")
    }
  }

  def stringAt(row: InternalRow, schema: StructType, column: String): String = {
    val index = schema.fieldIndex(column)
    require(!row.isNullAt(index), s"Redis column '$column' cannot be null")
    fromCatalyst(row, index, schema(index).dataType)
  }

  private def toCatalyst(value: String, dataType: DataType): Any = {
    if (value == null) {
      null
    } else {
      dataType match {
        case StringType => UTF8String.fromString(value)
        case IntegerType => value.toInt
        case LongType => value.toLong
        case DoubleType => value.toDouble
        case FloatType => value.toFloat
        case BooleanType => value.toBoolean
        case ShortType => value.toShort
        case ByteType => value.toByte
        case d: DecimalType => Decimal(new java.math.BigDecimal(value), d.precision, d.scale)
        case _ => throw new IllegalArgumentException(s"Unsupported Redis column type: $dataType")
      }
    }
  }

  private def toCatalystArray(value: Seq[_], dataType: DataType): Any = {
    dataType match {
      case ArrayType(StringType, _) =>
        new GenericArrayData(value.map {
          case null => null
          case str: String => UTF8String.fromString(str)
          case other => UTF8String.fromString(other.toString)
        }.toArray)
      case _ => value
    }
  }
}
