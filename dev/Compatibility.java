import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.spark.sql.SparkSession;

public class Compatibility {
  public static void main(String[] args) throws Exception {
    try (var spark = SparkSession.builder().appName("Redis compatibility").getOrCreate()) {
      spark.sparkContext().setLogLevel("WARN");
      if (!spark.version().equals(args[0])) throw new AssertionError(spark.version());
      System.out.println("Spark " + spark.version() + " Scala " + scala.util.Properties.versionNumberString());
      for (String name : List.of("io.github.sparkredis.connector.RedisDataSource",
          "io.github.sparkredis.connector.RedisDataWriter",
          "io.github.sparkredis.connector.RedisPartitionReader", "redis.clients.jedis.Jedis")) {
        Path source = Path.of(Class.forName(name).getProtectionDomain().getCodeSource().getLocation().toURI());
        if (!Files.isSameFile(source, Path.of(args[1]))) throw new AssertionError(source);
      }
      for (String kind : List.of("string", "hash", "set", "list", "zset", "wide")) {
        check(spark, kind, args[2]);
        System.out.println("PASS " + kind);
      }
    }
  }

  private static void check(SparkSession spark, String kind, String port) {
    String prefix = "cross:" + UUID.randomUUID() + ":";
    var options = Map.of("host", "127.0.0.1", "port", port, "type", kind.equals("wide") ? "hash" : kind,
        "key.prefix", prefix, "keys.pattern", prefix + "*", "ttl", "180", "read.pipeline.size", "2",
        "keys.per.partition", "3", "write.pipeline.size", "2", "read.collection.page.size", "2");
    String columns = switch (kind) {
      case "hash" -> "cast(id as string) as field, 'v' as value";
      case "wide" -> "cast(id+0.20 as decimal(9,2)) amount";
      case "zset" -> "cast(id as string) member, cast(id as double) score";
      default -> "cast(id as string) value";
    };
    boolean scalar = kind.equals("wide") || kind.equals("string");
    String key = scalar ? "id" : "id % 2";
    var input = spark.sql("select cast(" + key + " as string) as key, " + columns + " from range(11)");
    input.write().format("redis").options(options).mode("append").save();
    if (kind.equals("wide")) {
      input = input.where("cast(key as int) < 7");
      input.write().format("redis").options(options).mode("overwrite").save();
    }
    var reader = spark.read().format("redis").options(options);
    if (kind.equals("wide")) reader.schema(input.schema());
    var result = reader.load();
    if (kind.equals("list")) result = result.drop("index");
    String second = input.columns()[1];
    if (!result.orderBy("key", second).collectAsList().equals(input.orderBy("key", second).collectAsList())
        || result.count() != input.count()) throw new AssertionError(kind);
    if (kind.equals("list")) {
      var arrays = reader.option("list.read.mode", "array").load();
      if (arrays.count() != 2 || arrays.select("key").collectAsList().size() != 2 ||
          arrays.selectExpr("sum(size(values))").first().getLong(0) != 11) throw new AssertionError("list array");
    }
    if (scalar) {
      if (result.where("key = '1'").count() != 1 ||
          result.where("key in ('1', '2', 'missing')").count() != 2) throw new AssertionError("filters");
    }
  }
}
