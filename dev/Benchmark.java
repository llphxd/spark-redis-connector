import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.function.LongSupplier;
import org.apache.spark.sql.SparkSession;

public class Benchmark {
  private static final int N = 20000;

  public static void main(String[] args) throws Exception {
    try (var spark = SparkSession.builder().appName("Redis benchmark").getOrCreate()) {
      spark.sparkContext().setLogLevel("WARN");
      String prefix = "bench:" + UUID.randomUUID() + ":";
      var options = Map.of("host", "127.0.0.1", "port", args[2], "type", "string",
          "key.prefix", prefix, "keys.pattern", prefix + "*", "ttl", "600");
      var input = spark.sql("select cast(id as string) key, repeat('x',64) value from range(" + N + ")");
      for (String batch : new String[]{"1", "100"}) {
        measure("write " + batch, () -> {
          input.write().format("redis").options(options).option("write.pipeline.size", batch).mode("append").save();
          return N;
        }, N);
        var df = spark.read().format("redis").options(options).option("read.pipeline.size", batch).load();
        measure("read " + batch, () -> df.selectExpr("sum(length(value))").first().getLong(0), N * 64);
      }
      var df = spark.read().format("redis").options(options).load();
      measure("scan", () -> df.where("cast(key as int) = 9876").count(), 1);
      measure("lookup", () -> df.where("key = '9876'").count(), 1);
    }
  }

  private static void measure(String name, LongSupplier action, long expected) {
    long[] ms = new long[5];
    for (int i = -2; i < ms.length; i++) {
      long start = System.nanoTime();
      if (action.getAsLong() != expected) throw new AssertionError(name);
      if (i >= 0) ms[i] = (System.nanoTime() - start) / 1000000;
    }
    Arrays.sort(ms);
    System.out.println("BENCH " + name + " ms " + Arrays.toString(ms));
  }
}
