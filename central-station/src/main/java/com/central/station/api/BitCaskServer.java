package com.central.station.api;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;

import com.central.station.bitcask.BitcaskRiak;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

public class BitCaskServer {
    private final BitcaskRiak engine;
    private final HttpServer server;

    public BitCaskServer(BitcaskRiak engine, int port) throws IOException {
        this.engine = engine;
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        
        // Setup Endpoints
        this.server.createContext("/api/view-all", handleViewAll());
        this.server.createContext("/api/view-key", handleViewKey());
        
        this.server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
    }

    public void start() {
        server.start();
        System.out.println("BitCask API Server started on port " + server.getAddress().getPort());
    }

    public void stop() {
        server.stop(0);
        engine.close(); // Gracefully shut down the compaction threads
    }

    /**
     * Handles retrieving all keys and formatting them as CSV text.
     */
    private HttpHandler handleViewAll() {
        return (HttpExchange exchange) -> {
            StringBuilder csvResponse = new StringBuilder();
            csvResponse.append("key,value\n");

            // Loop through all keys in RAM, fetching the values from disk
            for (String key : engine.getAllKeys()) {
                byte[] valueBytes = engine.get(key);
                if (valueBytes != null) {
                    csvResponse.append(key).append(",")
                               .append(new String(valueBytes)).append("\n");
                }
            }

            byte[] responseBytes = csvResponse.toString().getBytes();
            exchange.sendResponseHeaders(200, responseBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(responseBytes);
            }
        };
    }

    /**
     * Handles retrieving a single key. (e.g., /api/view-key?key=station_1)
     */
    private HttpHandler handleViewKey() {
        return (HttpExchange exchange) -> {
            String query = exchange.getRequestURI().getQuery();
            String key = query != null && query.startsWith("key=") ? query.substring(4) : null;

            if (key == null) {
                exchange.sendResponseHeaders(400, -1); // Bad Request
                return;
            }

            byte[] valueBytes = engine.get(key);
            if (valueBytes == null) {
                exchange.sendResponseHeaders(404, -1); // Not Found
                return;
            }

            exchange.sendResponseHeaders(200, valueBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(valueBytes);
            }
        };
    }
}