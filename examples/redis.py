"""Run with spark-submit --jars <connector-all.jar> examples/redis.py."""
import os
from uuid import uuid4

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("redis-example").getOrCreate()
prefix = f"example:{uuid4()}:"
options = {
    "host": "127.0.0.1",
    "port": os.getenv("REDIS_TEST_PORT", "6379"),
    "type": "hash",
    "key.prefix": prefix,
    "keys.pattern": prefix + "*",
    "ttl": "300",
}
try:
    users = spark.createDataFrame([("1", "Alice", 30), ("2", "Bob", 27)], "key string, name string, age int")
    users.write.format("redis").options(**options).mode("append").save()
    result = spark.read.format("redis").options(**options).schema(users.schema).load()
    result.where("key IN ('1', '2')").orderBy("key").show()
finally:
    spark.stop()
