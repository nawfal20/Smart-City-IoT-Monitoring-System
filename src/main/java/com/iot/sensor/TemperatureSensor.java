package com.iot.sensor;

import java.util.Random;

public class TemperatureSensor implements Sensor {
    private final String id;
    private final double baseTemperature;
    private final Random random;
    private volatile boolean running;
    private final KafkaSender kafkaSender;

    public TemperatureSensor(String id, double baseTemperature, KafkaSender kafkaSender) {
        this.id = id;
        this.baseTemperature = baseTemperature;
        this.random = new Random();
        this.kafkaSender = kafkaSender;
    }

    @Override
    public String getSensorId() {
        return id;
    }

    @Override
    public String getType() {
        return "TEMPERATURE";
    }

    @Override
    public double readValue() {
        // Variation de la température entre -2.0 et +2.0 autour de baseTemperature
        return baseTemperature + (random.nextDouble() * 4.0 - 2.0);
    }

    @Override
    public void startSimulation() {
        running = true;
        new Thread(() -> {
            while (running) {
                double value = readValue();
                System.out.println("[Temp] Sensor " + id + " a généré: " + String.format("%.2f °C", value));
                
                if (kafkaSender != null) {
                    kafkaSender.sendData(id, "TEMPERATURE", value);
                }

                try {
                    Thread.sleep(2000); // Emits every 2 seconds
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    running = false;
                }
            }
        }, "Thread-TempSensor-" + id).start();
    }

    @Override
    public void stopSimulation() {
        running = false;
    }
}
