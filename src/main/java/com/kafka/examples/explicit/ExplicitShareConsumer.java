package com.kafka.examples.explicit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class ExplicitShareConsumer {
    private static String bootstrapServers = "localhost:9092";
    private static String groupId = "test";
    private static List<String> topics = new ArrayList<>();
    private static long sleepMs = 1000;

    public static void main(String[] args) {
        parseArguments(args);
        printParameters();

        Properties props = getProperties();
        final KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(props);
        final AtomicBoolean keepRunning = new AtomicBoolean(true);

        setupShutdownHook(consumer, keepRunning);
        runLoop(consumer, keepRunning);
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
                case "--group" -> {
                    if (i + 1 < args.length) {
                        String val = args[++i];
                        groupId = val.substring(0, Math.min(val.length(), MAX_STR_LEN));
                    }
                }
                case "--topic" -> {
                    if (i + 1 < args.length) {
                        String val = args[++i];
                        topics.add(val.substring(0, Math.min(val.length(), MAX_STR_LEN)));
                    }
                }
                case "--sleep" -> {
                    if (i + 1 < args.length) {
                        try {
                            long inputSleep = Long.parseLong(args[++i]);
                            sleepMs = Math.max(1, Math.min(10000, inputSleep));
                        } catch (NumberFormatException e) {
                            System.err.println("Invalid sleep value. Using default: " + sleepMs);
                        }
                    }
                }
            }
        }
        if (topics.isEmpty()) topics.add("foo");
    }

    private static void printParameters() {
        System.out.println("========================================");
        System.out.println("      KAFKA CONSUMER CONFIGURATION      ");
        System.out.println("========================================");
        System.out.println("Server (Bootstrap) : " + bootstrapServers);
        System.out.println("Group ID           : " + groupId);
        System.out.println("Subscribed Topics  : " + topics);
        System.out.println("Processing Sleep   : " + sleepMs + "ms");
        System.out.println("========================================\n");
    }

    private static Properties getProperties() {
        Properties props = new Properties();
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty("share.acknowledgement.mode", "explicit");
        return props;
    }

    private static void setupShutdownHook(KafkaShareConsumer<String, String> consumer, AtomicBoolean keepRunning) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            keepRunning.set(false);
            consumer.wakeup();
        }));
    }

    private static void process(ConsumerRecord<String, String> record) {
        System.out.printf(
            "Topic: %s\t | Key: %s\t | Value: %s\t | Offset: %s%n", 
            record.topic(), record.key(), record.value(), record.offset()
        );
    }

    private static void runLoop(KafkaShareConsumer<String, String> consumer, AtomicBoolean keepRunning) {
        try (consumer) {
            consumer.subscribe(topics);
            while (keepRunning.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        process(record);
                        consumer.acknowledge(record, AcknowledgeType.ACCEPT);
                        Thread.sleep(sleepMs);
                    } catch (InterruptedException e) {
                        throw e;
                    } catch (Exception e) {
                        consumer.acknowledge(record, AcknowledgeType.REJECT);
                    }
                }
                consumer.commitAsync();
            }
        } catch (InterruptedException e) {
            System.out.println("Consumer got interupted...");
        }
    }
}
