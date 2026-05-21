package com.weather;

import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

public class kafkaConsumer {
    public static void main(String[] args) {
        System.out.println("This is a placeholder for the Kafka consumer implementation in weather-station.");
        System.out.println("The real consumer has been moved to central-station.");
        
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "weather-archiver-group");
        props.put("enable.auto.commit", "false");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of("weather-readings"));

        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(10);
            for (ConsumerRecord<String, String> record : records) {
                String data = EnvelopeWrapper.unwrap(record.value());
                System.out.printf("Consumed message: key=%s, value=%s, offset=%d%n",
                        record.key(), data, record.offset());
            }
        }
    }
}
