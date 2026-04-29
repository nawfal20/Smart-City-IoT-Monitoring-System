package com.iot.sensor;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.Properties;

public class KafkaSender {
    private final KafkaProducer<String, String> producer;
    private final String topic;

    public KafkaSender(String bootstrapServers, String topic) {
        this.topic = topic;
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        this.producer = new KafkaProducer<>(props);
    }

    public void sendData(String sensorId, String type, double value) {
        // Build simple JSON
        long timestamp = Instant.now().toEpochMilli();
        String jsonPayload = String.format("{\"sensorId\":\"%s\",\"type\":\"%s\",\"value\":%s,\"timestamp\":%d}",
                sensorId, type, String.format(java.util.Locale.US, "%.2f", value), timestamp);
        
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, sensorId, jsonPayload);
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                System.err.println("Erreur d'envoi Kafka: " + exception.getMessage());
            }
        });
    }

    public void close() {
        producer.close();
    }
}
