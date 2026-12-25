package store.geometal;

import java.io.BufferedWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/** Write the oracle's input and Kafka from the same deterministic sequence. */
public final class Produce {
    static final int PARTITIONS = 4;
    private final BufferedWriter source;
    private final KafkaProducer<String, String> broker;
    private final AtomicReference<Exception> failed = new AtomicReference<>();
    private final String topic;
    private long sequence;

    private Produce(String topic, BufferedWriter source, KafkaProducer<String, String> broker) {
        this.topic = topic;
        this.source = source;
        this.broker = broker;
    }

    private void send(int order, String delivery, int points) throws Exception {
        int shop = order % 32;
        long timestamp = 1700000000000L + 5L * order - (order % 97 == 0 ? 12000 : 0);
        int cents = 100 + (int) ((order * 7919L) % 100000);
        String row = (++sequence) + "," + delivery + "," + shop + "," + order
                + "," + timestamp + "," + cents + "," + points;
        source.write(row);
        source.newLine();
        // All versions of an order share a Kafka partition and preserve arrival order.
        var record = new ProducerRecord<>(topic, shop % PARTITIONS, String.valueOf(shop), row);
        broker.send(record, (metadata, error) -> {
            if (error != null) failed.compareAndSet(null, error);
        });
    }

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", args[0]);
        String topic = args[1];
        Path root = Path.of(args[2]);
        int count = Integer.parseInt(args[3]);
        try (var admin = Admin.create(props)) {
            admin.createTopics(List.of(new NewTopic(topic, PARTITIONS, (short) 1))).all().get();
        }
        props.put("acks", "all");
        props.put("enable.idempotence", "true");
        props.put("compression.type", "lz4");
        props.put("linger.ms", "5");
        try (var broker = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer());
             var source = Files.newBufferedWriter(root.resolve("deliveries.csv"))) {
            Produce generator = new Produce(topic, source, broker);
            for (int i = 1; i <= count; i++) {
                int points = 1 + i % 100;
                generator.send(i, "a" + i, points);
                if (i % 50 == 0) generator.send(i, "a" + i, points);
                if (i % 100 == 0) generator.send(i, "b" + i, points);
                if (i % 1000 == 0) generator.send(i, "c" + i, points + 1);
            }
            broker.flush();
            if (generator.failed.get() != null) throw generator.failed.get();
            Files.writeString(root.resolve("sent"), Long.toString(generator.sequence));
        }
    }
}
