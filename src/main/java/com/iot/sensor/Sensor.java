package com.iot.sensor;

public interface Sensor {
    String getSensorId();
    String getType();
    double readValue();
    void startSimulation();
    void stopSimulation();
}
