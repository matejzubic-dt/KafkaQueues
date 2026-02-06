package com.kafka.examples.basic;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

public class BasicProducer {
    private static String bootstrapServers = "localhost:9092";
    private static String topicName = "foo";
    private static long sleepMs = 1000;

    public static void main(String[] args) {
        parseArguments(args);
        printParameters();

        Properties props = getProperties();
        final Producer<String, String> producer = new KafkaProducer<>(props);
        final AtomicBoolean keepRunning = new AtomicBoolean(true);

        setupShutdownHook(producer, keepRunning);
        runProducerLoop(producer, keepRunning);
    }

    private static void parseArguments(String[] args) {
        final int MAX_STR_LEN = 255;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--server" -> {
                    if (i + 1 < args.length) {
                        String val = args[++i];
                        bootstrapServers = val.substring(0, Math.min(val.length(), MAX_STR_LEN));
                    }
                }
                case "--topic" -> {
                    if (i + 1 < args.length) {
                        String val = args[++i];
                        topicName = val.substring(0, Math.min(val.length(), MAX_STR_LEN));
                    }
                }
                case "--sleep" -> {
                    if (i + 1 < args.length) {
                        try {
                            long inputSleep = Long.parseLong(args[++i]);
                            sleepMs = Math.max(1, Math.min(10000, inputSleep));
                        } catch (NumberFormatException e) {
                            System.err.println("Invalid sleep value. Using default.");
                        }
                    }
                }
            }
        }
    }

    private static void printParameters() {
        System.out.println("==================================");
        System.out.println("   KAFKA PRODUCER CONFIGURATION   ");
        System.out.println("==================================");
        System.out.println("Server (Bootstrap) : " + bootstrapServers);
        System.out.println("Target Topic       :" + topicName);
        System.out.println("Sleep Interval     : " + sleepMs + "ms");
        System.out.println("==================================\n");
    }

    private static Properties getProperties() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        return props;
    }

    private static void setupShutdownHook(Producer<String, String> producer, AtomicBoolean keepRunning) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try (producer) {
                System.out.println("\n[SHUTDOWN] Closing producer...");
                keepRunning.set(false);
            }
        }));
    }

    private static void runProducerLoop(Producer<String, String> producer, AtomicBoolean keepRunning) {
        int i = 0;
        try (producer) {
            while (keepRunning.get()) {
                ProducerRecord<String, String> record = new ProducerRecord<>(topicName, Integer.toString(i), "msg-" + i);
                RecordMetadata metadata = producer.send(record).get();
                System.out.printf("Sent: %s to %s [p=%d, o=%d]%n", record.value(), topicName, metadata.partition(), metadata.offset());
                i++;
                Thread.sleep(sleepMs);
            }
        } catch (Exception e) {
            if (keepRunning.get()) e.printStackTrace();
            else System.out.println("Producer got interupted...");
        }
    }
}
