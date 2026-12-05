import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Real-time Kafka Streams topology for e-commerce order processing:
 *  1. Filters high-value orders (total >= 100.0) into 'streams-orders-high-value'.
 *  2. Maintains a stateful KTable count per customer key into 'streams-customer-order-counts'.
 */
public class OrderStreamProcessor {

    private static final Pattern TOTAL_PATTERN = Pattern.compile("\"total\"\\s*:\\s*([0-9]+(?:\\.[0-9]+)?)");

    static double extractTotal(String jsonPayload) {
        if (jsonPayload == null) {
            return 0.0;
        }
        Matcher m = TOTAL_PATTERN.matcher(jsonPayload);
        if (m.find()) {
            try {
                return Double.parseDouble(m.group(1));
            } catch (NumberFormatException ignored) {
                return 0.0;
            }
        }
        return 0.0;
    }

    public static void main(String[] args) {
        String bootstrap = System.getenv().getOrDefault("BOOTSTRAP_SERVERS", "kafka:29092");
        String appId = System.getenv().getOrDefault("STREAMS_APP_ID", "order-streams-processor-v1");

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        // Flush stateful KTable updates quickly for local dev/testing
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 500);

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> orders = builder.stream(
                "streams-orders-input",
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // 1. Stateless filter: route high-value orders (>= 100.0)
        orders
            .filter((key, value) -> extractTotal(value) >= 100.0)
            .to("streams-orders-high-value", Produced.with(Serdes.String(), Serdes.String()));

        // 2. Stateful aggregation: count orders per customer key
        KTable<String, Long> customerCounts = orders
            .groupByKey()
            .count(Materialized.as("customer-order-counts-store"));

        customerCounts
            .toStream()
            .mapValues(count -> "total_orders=" + count)
            .to("streams-customer-order-counts", Produced.with(Serdes.String(), Serdes.String()));

        Topology topology = builder.build();
        System.out.println(topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);
        CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread("streams-shutdown-hook") {
            @Override
            public void run() {
                streams.close();
                latch.countDown();
            }
        });

        try {
            streams.start();
            System.out.println("OrderStreamProcessor started against " + bootstrap);
            latch.await();
        } catch (Throwable e) {
            System.exit(1);
        }
        System.exit(0);
    }
}
