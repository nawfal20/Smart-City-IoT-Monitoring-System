package com.iot.consumer;

public class ConsumerApp {

    public static void main(String[] args) {
        KafkaToInfluxConsumer consumer = new KafkaToInfluxConsumer();

        // Crochet pour fermer les connexions (base de données et réseau) gracieusement (Ctrl+C)
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n--- Arrêt du consommateur Kafka-InfluxDB en cours... ---");
            consumer.shutdown();
        }));

        // La méthode tourne en boucle infinie jusqu'à l'arrêt
        consumer.startConsuming();
    }
}
