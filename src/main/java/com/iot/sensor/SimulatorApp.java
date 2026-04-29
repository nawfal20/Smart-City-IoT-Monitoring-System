package com.iot.sensor;

import java.util.Arrays;
import java.util.List;

public class SimulatorApp {

    public static void main(String[] args) {
        System.out.println("=========================================");
        System.out.println("--- Démarrage du Simulateur de Capteurs ---");
        System.out.println("=========================================\n");

        // Initialisation de Kafka pour le topic défini dans docker-compose ("raw-sensors")
        // Assurez-vous que localhost:9092 correspond au port exposé de Kafka sur votre machine
        KafkaSender kafkaSender = new KafkaSender("localhost:9092", "raw-sensors");

        List<Sensor> sensors = Arrays.asList(
                new TemperatureSensor("TEMP-001", 22.5, kafkaSender),
                new CO2Sensor("CO2-001", 410.0, kafkaSender)
        );

        // Démarrage des capteurs
        for (Sensor sensor : sensors) {
            sensor.startSimulation();
        }

        // Action sur l'arrêt propre (Ctrl+C par exemple)
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n--- Arrêt des capteurs en cours... ---");
            for (Sensor sensor : sensors) {
                sensor.stopSimulation();
            }
            kafkaSender.close();
            System.out.println("Simulation terminée.");
        }));
    }
}
