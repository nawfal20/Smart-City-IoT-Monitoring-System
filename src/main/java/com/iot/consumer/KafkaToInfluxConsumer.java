package com.iot.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Properties;

public class KafkaToInfluxConsumer {

    // Configuration Kafka
    private final KafkaConsumer<String, String> consumer;
    private final String topic = "raw-sensors";

    // Configuration InfluxDB
    private final InfluxDBClient influxDBClient;
    private final WriteApiBlocking writeApi;
    private final String bucket = "smartcity";
    private final String org = "smartcity-org";

    private final ObjectMapper mapper = new ObjectMapper();
    private volatile boolean running = true;

    public KafkaToInfluxConsumer() {
        // --- 1. Initialisation de Kafka Consumer ---
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "influx-writer-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(topic));

        // --- 2. Initialisation du client InfluxDB ---
        // Utilisation des identifiants exacts de votre docker-compose.yml
        String url = "http://localhost:8086";
        char[] token = "smartcity-influx-token-dev".toCharArray();
        this.influxDBClient = InfluxDBClientFactory.create(url, token, org, bucket);
        this.writeApi = influxDBClient.getWriteApiBlocking();
    }

    public void startConsuming() {
        System.out.println("==================================================");
        System.out.println("--- Démarrage du Pont (Consumer): Kafka -> InfluxDB ---");
        System.out.println("==================================================\n");
        
        try {
            while (running) {
                // Écoute Kafka toutes les secondes
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    processRecord(record.value());
                }
            }
        } catch (Exception e) {
            System.err.println("Erreur avec le Consumer Kafka : " + e.getMessage());
        } finally {
            closeAll();
        }
    }

    private void processRecord(String jsonValue) {
        try {
            // Lecture du format JSON envoyé par le simulateur Java
            JsonNode payload = mapper.readTree(jsonValue);
            String sensorId = payload.get("sensorId").asText();
            String type = payload.get("type").asText();
            double value = payload.get("value").asDouble();
            long timestamp = payload.get("timestamp").asLong();

            // Création du "Point" InfluxDB
            // Dans InfluxDB, les "Tags" sont indexés (utile pour filtrer "TEMPERATURE" ou l'id temp-001)
            // Les "Fields" contiennent la donnée réelle brute non-indexée (la valeur)
            Point point = Point.measurement("sensor_data")
                    .addTag("sensor_id", sensorId)
                    .addTag("sensor_type", type)
                    .addField("value", value)
                    .time(Instant.ofEpochMilli(timestamp), WritePrecision.MS);

            // Sauvegarde dans la base de données temporelle
            writeApi.writePoint(point);
            System.out.println("✅ [InfluxDB] Sauvegardé : " + type + " (" + sensorId + ") = " + value);

        } catch (Exception e) {
            System.err.println("❌ Erreur de lecture de JSON ou insertion InfluxDB : " + e.getMessage());
        }
    }

    public void shutdown() {
        this.running = false;
    }

    private void closeAll() {
        if (consumer != null) consumer.close();
        if (influxDBClient != null) influxDBClient.close();
        System.out.println("Ressources fermées proprement.");
    }
}
