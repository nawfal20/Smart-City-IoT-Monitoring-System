package com.iot.sensor;

import java.util.Random;

public class CO2Sensor implements Sensor {
    private final String id;
    private final double baseCO2ppm;
    private final Random random;
    private volatile boolean running;
    private final KafkaSender kafkaSender;

    public CO2Sensor(String id, double baseCO2ppm, KafkaSender kafkaSender) {
        this.id = id;
        this.baseCO2ppm = baseCO2ppm;
        this.random = new Random();
        this.kafkaSender = kafkaSender;
    }

    @Override
    public String getSensorId() {
        return id;
    }

    @Override
    public String getType() {
        return "CO2";
    }

    @Override
    public double readValue() {
        // Variation du CO2 de +/- 50 ppm autour de la base
        return baseCO2ppm + (random.nextDouble() * 100.0 - 50.0);
    }

    @Override
    public void startSimulation() {
        running = true;
        new Thread(() -> {
            while (running) {
                double value = readValue();
                System.out.println("[CO2] Sensor " + id + " a généré: " + Math.round(value) + " ppm");
                
                if (kafkaSender != null) {
                    kafkaSender.sendData(id, "CO2", value);
                }

                try {
                    Thread.sleep(3000); // Emits every 3 seconds
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    running = false;
                }
            }
        }, "Thread-CO2Sensor-" + id).start();
    }

    @Override
    public void stopSimulation() {
        running = false;
    }
}
