package com.weather;

public class StationLauncher {

    public static void main(String[] args) throws Exception {
        System.out.println("Starting 10 weather stations...");

        // Start 10 fake stations
        for (int i = 1; i <= 10; i++) {
            final long stationId = i;
            Thread thread = new Thread(() -> {
                try {
                    new WeatherStation(stationId).run();
                } catch (Exception e) {
                    System.err.println("Station " + stationId
                            + " error: " + e.getMessage());
                }
            });
            thread.setName("Station-" + i);
            thread.start();
            System.out.println("Station " + i + " started!");
        }

        // Start Open-Meteo adapter in separate thread to get the data from the API (to 2hrb from rate limiting )
        Thread meteoThread = new Thread(() -> {
            new OpenMeteoAdapter().start();
        });
        meteoThread.setName("OpenMeteo-Adapter");
        meteoThread.start();
        System.out.println("Open-Meteo adapter started!");

        // Start Rain Detector in separate thread
        Thread rainThread = new Thread(() -> {
            try {
                RainDetector.main(null);
            } catch (Exception e) {
                System.err.println("RainDetector error: " + e.getMessage());
            }
        });
        rainThread.setName("Rain-Detector");
        rainThread.start();
        System.out.println("Rain detector started!");

        Thread.currentThread().join();
    }
}