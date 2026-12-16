// W13 "Custom vs Kafka Streams": the 1-minute tumbling aggregate with late-data handling, written with Kafka Streams,
// fed the same Kafka topic (the API's Stage 2 JSON envelope) as the custom processor (services/processor).
//
// Semantics, kept as close to the custom processor as the DSL allows:
//   event time    occurred_at of the envelope (a TimestampExtractor); invalid -> dropped by Kafka Streams
//   key           tenant_id|type (a repartition: the custom processor keeps one lane per source partition instead)
//   window        1 minute, tumbling, [start, start + 1 min)
//   lateness      grace = GRACE_MS (default 130 s = the processor's OUT_OF_ORDERNESS_MS 10 s + ALLOWED_LATENESS_MS 120 s):
//                 a record is accepted while stream time < window end + grace, then dropped (dropped-records metric)
//   emission      finals only: suppress(untilWindowCloses), like the processor with EARLY_EMIT=false
//   output        OUTPUT_TOPIC, key tenant|type|window_start_ms, JSON {tenant_id, type, window_start, cnt, value_cnt,
//                 sum_value, min_value, max_value}
//   state         RocksDB window store + in-memory suppression buffer, both with changelog topics
//   guarantee     GUARANTEE = at_least_once | exactly_once_v2
//
// Env: APP_ID (required), INPUT_TOPIC (required), OUTPUT_TOPIC (required), KAFKA_BROKERS [localhost:9092,9094,9096],
//      GUARANTEE [at_least_once], STATE_DIR [/tmp/kafka-streams], THREADS [1], COMMIT_INTERVAL_MS [Kafka Streams
//      default: 30000 for at_least_once, 100 for exactly_once_v2], SESSION_TIMEOUT_MS [10000], GRACE_MS [130000],
//      REPLICATION [3], METRICS_PORT [8040].
// HTTP on METRICS_PORT: /metrics (Prometheus text) and /health (200 once RUNNING).
package eventpulse.w13;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.WindowStore;

public final class Main {
  static final ObjectMapper JSON = new ObjectMapper();

  // Progress and counters for /metrics.
  static final Map<Integer, Long> POSITIONS = new ConcurrentHashMap<>(); // next offset per source partition
  static final AtomicLong RECORDS = new AtomicLong();
  static final AtomicLong BAD = new AtomicLong();
  static final AtomicLong OUTPUT = new AtomicLong();
  static final AtomicLong RESTORED = new AtomicLong();
  static final long STARTED_NS = System.nanoTime();
  static volatile long restoreStartNs = 0;
  static volatile double restoreSeconds = 0;
  static volatile double runningAfterSeconds = -1;

  static String env(String k, String d) {
    String v = System.getenv(k);
    return v == null || v.isEmpty() ? d : v;
  }

  static String need(String k) {
    String v = System.getenv(k);
    if (v == null || v.isEmpty()) throw new IllegalArgumentException(k + " is required");
    return v;
  }

  // TOPOLOGY BEGIN
  /** The aggregate of one (tenant, type, 1-minute window). */
  public static final class Agg {
    public long cnt;
    public long valueCnt;
    public double sum;
    public Double min;
    public Double max;

    Agg add(double v) {
      cnt++;
      if (!Double.isNaN(v)) {
        valueCnt++;
        sum += v;
        min = min == null ? v : Math.min(min, v);
        max = max == null ? v : Math.max(max, v);
      }
      return this;
    }
  }

  static <T> Serde<T> jsonSerde(Class<T> cls) {
    Serializer<T> ser = (topic, data) -> {
      try {
        return data == null ? null : JSON.writeValueAsBytes(data);
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    };
    Deserializer<T> de = (topic, bytes) -> {
      try {
        return bytes == null ? null : JSON.readValue(bytes, cls);
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    };
    return Serdes.serdeFrom(ser, de);
  }

  /** Event time = occurred_at of the envelope. A negative result makes Kafka Streams drop the record. */
  public static final class OccurredAt implements TimestampExtractor {
    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
      try {
        return Instant.parse(JSON.readTree((byte[]) record.value()).get("occurred_at").asText()).toEpochMilli();
      } catch (Exception e) {
        BAD.incrementAndGet();
        return -1;
      }
    }
  }

  /** Records how far each source partition has been read (for the bench's drain time); passes the record on. */
  static final class Progress implements FixedKeyProcessor<String, byte[], byte[]> {
    private FixedKeyProcessorContext<String, byte[]> ctx;

    @Override
    public void init(FixedKeyProcessorContext<String, byte[]> context) {
      ctx = context;
    }

    @Override
    public void process(FixedKeyRecord<String, byte[]> record) {
      ctx.recordMetadata().ifPresent(m -> POSITIONS.merge(m.partition(), m.offset() + 1, Math::max));
      RECORDS.incrementAndGet();
      ctx.forward(record);
    }
  }

  static Topology topology(String input, String output, long graceMs) {
    StreamsBuilder b = new StreamsBuilder();
    b.stream(input, Consumed.with(Serdes.String(), Serdes.ByteArray()).withTimestampExtractor(new OccurredAt()))
        .processValues(Progress::new)
        .flatMap((key, bytes) -> {
          try {
            JsonNode n = JSON.readTree(bytes);
            JsonNode p = n.get("payload");
            double v = p != null && p.has("value") && p.get("value").isNumber() ? p.get("value").asDouble() : Double.NaN;
            return List.of(KeyValue.pair(n.get("tenant_id").asText() + "|" + n.get("type").asText(), v));
          } catch (Exception e) {
            BAD.incrementAndGet();
            return List.<KeyValue<String, Double>>of();
          }
        })
        .groupByKey(Grouped.with("by-type", Serdes.String(), Serdes.Double()))
        .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofMillis(graceMs)))
        .aggregate(Agg::new, (key, v, agg) -> agg.add(v),
            Materialized.<String, Agg, WindowStore<Bytes, byte[]>>as("agg-1m").withKeySerde(Serdes.String()).withValueSerde(jsonSerde(Agg.class)))
        .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()).withName("finals"))
        .toStream()
        .map((wk, agg) -> {
          String[] tt = wk.key().split("\\|", 2);
          ObjectNode o = JSON.createObjectNode();
          o.put("tenant_id", tt[0]);
          o.put("type", tt.length > 1 ? tt[1] : "");
          o.put("window_start", wk.window().start());
          o.put("cnt", agg.cnt);
          o.put("value_cnt", agg.valueCnt);
          o.put("sum_value", agg.sum);
          if (agg.min == null) o.putNull("min_value"); else o.put("min_value", agg.min);
          if (agg.max == null) o.putNull("max_value"); else o.put("max_value", agg.max);
          return KeyValue.pair(wk.key() + "|" + wk.window().start(), o.toString());
        })
        .peek((k, v) -> OUTPUT.incrementAndGet())
        .to(output, Produced.with(Serdes.String(), Serdes.String()));
    return b.build();
  }
  // TOPOLOGY END

  public static void main(String[] args) throws Exception {
    String appId = need("APP_ID");
    String input = need("INPUT_TOPIC");
    String output = need("OUTPUT_TOPIC");
    long graceMs = Long.parseLong(env("GRACE_MS", "130000"));
    int session = Integer.parseInt(env("SESSION_TIMEOUT_MS", "10000"));

    Properties p = new Properties();
    p.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
    p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, env("KAFKA_BROKERS", "localhost:9092,localhost:9094,localhost:9096"));
    p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, env("GUARANTEE", "at_least_once"));
    p.put(StreamsConfig.STATE_DIR_CONFIG, env("STATE_DIR", "/tmp/kafka-streams"));
    p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, env("THREADS", "1"));
    p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, env("REPLICATION", "3"));
    if (!env("COMMIT_INTERVAL_MS", "").isEmpty()) p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, env("COMMIT_INTERVAL_MS", ""));
    p.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");
    p.put(StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), String.valueOf(session));
    p.put(StreamsConfig.consumerPrefix(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG), String.valueOf(Math.max(500, session / 3)));

    Topology t = topology(input, output, graceMs);
    System.out.println("[w13-ks] " + appId + " " + p.getProperty(StreamsConfig.PROCESSING_GUARANTEE_CONFIG) + " grace " + graceMs + " ms\n" + t.describe());
    KafkaStreams streams = new KafkaStreams(t, p);
    streams.setStateListener((now, before) -> {
      System.out.println("[w13-ks] state " + before + " -> " + now);
      if (now == KafkaStreams.State.RUNNING && runningAfterSeconds < 0) runningAfterSeconds = (System.nanoTime() - STARTED_NS) / 1e9;
    });
    streams.setGlobalStateRestoreListener(new StateRestoreListener() {
      @Override
      public void onRestoreStart(TopicPartition tp, String store, long start, long end) {
        if (restoreStartNs == 0) restoreStartNs = System.nanoTime();
        System.out.println("[w13-ks] restore " + store + " " + tp + " offsets " + start + ".." + end);
      }

      @Override
      public void onBatchRestored(TopicPartition tp, String store, long batchEnd, long n) {
        RESTORED.addAndGet(n);
      }

      @Override
      public void onRestoreEnd(TopicPartition tp, String store, long total) {
        restoreSeconds = (System.nanoTime() - restoreStartNs) / 1e9;
      }
    });
    streams.setUncaughtExceptionHandler(e -> {
      e.printStackTrace();
      return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
    });

    HttpServer http = HttpServer.create(new InetSocketAddress(Integer.parseInt(env("METRICS_PORT", "8040"))), 0);
    http.createContext("/metrics", ex -> reply(ex, 200, metrics(streams, p.getProperty(StreamsConfig.STATE_DIR_CONFIG) + "/" + appId)));
    http.createContext("/health", ex -> {
      KafkaStreams.State s = streams.state();
      reply(ex, s == KafkaStreams.State.RUNNING ? 200 : 503, s + "\n");
    });
    http.start();

    CountDownLatch done = new CountDownLatch(1);
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      streams.close(Duration.ofSeconds(10));
      http.stop(0);
      done.countDown();
    }));
    streams.start();
    done.await();
  }

  static void reply(HttpExchange ex, int code, String body) throws IOException {
    byte[] b = body.getBytes(StandardCharsets.UTF_8);
    ex.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4");
    ex.sendResponseHeaders(code, b.length);
    try (OutputStream o = ex.getResponseBody()) {
      o.write(b);
    }
  }

  static double streamsMetric(KafkaStreams s, String name) {
    double sum = 0;
    for (Map.Entry<MetricName, ? extends Metric> e : s.metrics().entrySet()) {
      if (!e.getKey().name().equals(name)) continue;
      Object v = e.getValue().metricValue();
      if (v instanceof Number n && !Double.isNaN(n.doubleValue()) && !Double.isInfinite(n.doubleValue())) sum += n.doubleValue();
    }
    return sum;
  }

  static long dirBytes(String dir) {
    Path d = Paths.get(dir);
    if (!Files.exists(d)) return 0;
    try (Stream<Path> w = Files.walk(d)) {
      return w.filter(Files::isRegularFile).mapToLong(f -> {
        try {
          return Files.size(f);
        } catch (IOException e) {
          return 0;
        }
      }).sum();
    } catch (IOException | RuntimeException e) {
      return 0;
    }
  }

  static long rssBytes() {
    try {
      for (String line : Files.readAllLines(Paths.get("/proc/self/status"))) {
        if (line.startsWith("VmRSS:")) return Long.parseLong(line.replaceAll("[^0-9]", "")) * 1024;
      }
    } catch (IOException | NumberFormatException e) {
      // not Linux
    }
    return 0;
  }

  static String metrics(KafkaStreams s, String stateDir) {
    StringBuilder b = new StringBuilder();
    b.append("# HELP w13_ks_records_total Source records read by this process.\n# TYPE w13_ks_records_total counter\n");
    b.append("w13_ks_records_total ").append(RECORDS.get()).append('\n');
    b.append("# TYPE w13_ks_input_position gauge\n");
    POSITIONS.forEach((part, off) -> b.append("w13_ks_input_position{partition=\"").append(part).append("\"} ").append(off).append('\n'));
    b.append("# TYPE w13_ks_bad_records_total counter\nw13_ks_bad_records_total ").append(BAD.get()).append('\n');
    b.append("# TYPE w13_ks_output_total counter\nw13_ks_output_total ").append(OUTPUT.get()).append('\n');
    b.append("# HELP w13_ks_dropped_records_total Kafka Streams dropped-records-total (late beyond grace, invalid timestamps).\n");
    b.append("# TYPE w13_ks_dropped_records_total counter\nw13_ks_dropped_records_total ").append(streamsMetric(s, "dropped-records-total")).append('\n');
    b.append("# TYPE w13_ks_process_total counter\nw13_ks_process_total ").append(streamsMetric(s, "process-total")).append('\n');
    b.append("# TYPE w13_ks_commit_total counter\nw13_ks_commit_total ").append(streamsMetric(s, "commit-total")).append('\n');
    b.append("# TYPE w13_ks_restored_records_total counter\nw13_ks_restored_records_total ").append(RESTORED.get()).append('\n');
    b.append("# TYPE w13_ks_restore_seconds gauge\nw13_ks_restore_seconds ").append(restoreSeconds).append('\n');
    b.append("# TYPE w13_ks_running_after_seconds gauge\nw13_ks_running_after_seconds ").append(runningAfterSeconds).append('\n');
    b.append("# TYPE w13_ks_state gauge\nw13_ks_state{state=\"").append(s.state()).append("\"} 1\n");
    b.append("# TYPE w13_ks_state_dir_bytes gauge\nw13_ks_state_dir_bytes ").append(dirBytes(stateDir)).append('\n');
    double cpu = ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime() / 1e9;
    b.append("# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total ").append(cpu).append('\n');
    b.append("# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes ").append(rssBytes()).append('\n');
    b.append("# TYPE w13_ks_heap_used_bytes gauge\nw13_ks_heap_used_bytes ").append(ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed()).append('\n');
    return b.toString();
  }
}
