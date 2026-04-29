package com.iot;

import com.iot.consumer.ConsumerApp;
import com.iot.sensor.SimulatorApp;

public class StartAll {
    
    public static void main(String[] args) {
        System.out.println("=========================================");
        System.out.println("🚀 Lancement global du projet IoT SmartCity");
        System.out.println("=========================================\n");

        // 1. Démarrage des capteurs (qui utiliseront des threads en arrière-plan)
        SimulatorApp.main(args);
        
        // 2. Démarrage du consommateur Kafka (qui tournera en boucle continue)
        ConsumerApp.main(args);
    }
}
