package com.weather;

/**
 * LOCAL DEVELOPMENT ONLY — NOT for production/K8s use.
 *
 * This launcher simulates the full 10-station cluster inside a single JVM
 * for quick local testing without Docker or Kubernetes.
 *
 * In production, each station runs as its own process/pod via WeatherStation.main(),
 * receiving its STATION_ID from the environment.
 *
 * Usage:  mvn exec:java -Dexec.mainClass="com.weather.StationLauncher"
 */
public class StationLauncher {

    private static final int NUM_STATIONS = 10;

    public static void main(String[] args) {
        System.out.println("==========================================================");
        System.out.println(" LOCAL DEV MODE — Launching " + NUM_STATIONS + " stations in-process");
        System.out.println(" WARNING: Do NOT use this in Docker/K8s. Use WeatherStation");
        System.out.println("          with STATION_ID env var for production deployment.");
        System.out.println("==========================================================");

        // Launch each station in its own thread
        for (int i = 1; i <= NUM_STATIONS; i++) {
            final int stationId = i;
            Thread thread = new Thread(() -> {
                WeatherStation station = new WeatherStation(stationId);
                station.start();
            });
            thread.setName("Station-" + i);
            thread.setDaemon(false);
            thread.start();
            System.out.println("  → Station " + i + " started.");
        }

        // Optionally start Open-Meteo adapter in separate thread
        Thread meteoThread = new Thread(() -> {
            new OpenMeteoAdapter().start();
        });
        meteoThread.setName("OpenMeteo-Adapter");
        meteoThread.start();
        System.out.println("  → Open-Meteo adapter started.");

        // Optionally start Rain Detector in separate thread
        Thread rainThread = new Thread(() -> {
            try {
                RainDetector.main(null);
            } catch (Exception e) {
                System.err.println("RainDetector error: " + e.getMessage());
            }
        });
        rainThread.setName("Rain-Detector");
        rainThread.start();
        System.out.println("  → Rain detector started.");

        // Keep main thread alive
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            System.out.println("StationLauncher interrupted, exiting.");
        }
    }
}