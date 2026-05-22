package com.central.station.sync;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;

public class ElasticsearchSyncTask implements Runnable {

    private final String parquetBasePath;
    private final String esHostName;
    private final int esPort;

    public ElasticsearchSyncTask(String parquetBasePath, String esHostName, int esPort) {
        this.parquetBasePath = parquetBasePath;
        this.esHostName = esHostName;
        this.esPort = esPort;

        try {
            Class.forName("org.duckdb.DuckDBDriver");
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }
    }

    @Override
    public void run() {
        System.out.println("Starting Elasticsearch sync task...");

        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:"); RestClient restClient = RestClient.builder(new HttpHost(esHostName, esPort, "http")).build()) {

            Statement stmt = connection.createStatement();

            ResultSet rs;
            try {

                String exportSQL = "SELECT * FROM read_parquet('" + parquetBasePath + "/**/*.parquet');";

                rs = stmt.executeQuery(exportSQL);
                System.out.println(rs.getMetaData().getColumnCount() + " columns found in Parquet files.");
            } catch (Exception e) {
                System.out.println("No parquet files found or error reading them: " + e.getMessage());
                return;
            }

            StringBuilder bulkRequestBody = new StringBuilder();
            int count = 0;

            while (rs.next()) {
                long s_no = rs.getLong("s_no");
                Long stationId = rs.getLong("station_id");
                long timestamp = rs.getLong("timestamp");
                double temperature = rs.getDouble("temperature");
                String batteryStatus = rs.getString("battery_status");
                double humidity = rs.getDouble("humidity");
                int year = rs.getInt("year");
                int month = rs.getInt("month");
                int day = rs.getInt("day");

                String uniqueId = stationId + "_" + timestamp;

                String actionMetaData = String
                        .format("{ \"index\" : { \"_index\" : \"weather_data\", \"_id\" : \"%s\" } }%n", uniqueId);

                String document = String.format(
                        "{ \"s_no\": %d, \"station_id\": \"%d\", \"timestamp\": %d, \"temperature\": %f, \"battery_status\": \"%s\", \"humidity\": %f, \"year\": %d, \"month\": %d, \"day\": %d }%n",
                        s_no, stationId, timestamp, temperature, batteryStatus, humidity, year, month, day);

                bulkRequestBody.append(actionMetaData);
                bulkRequestBody.append(document);
                count++;

                // If bulk is too large, send in batches (e.g., 5000 docs)
                if (count % 5000 == 0) {
                    sendBulkRequest(restClient, bulkRequestBody.toString());
                    bulkRequestBody.setLength(0); // Clear the buffer
                }
            }

            // Send any remaining documents
            if (bulkRequestBody.length() > 0) {
                sendBulkRequest(restClient, bulkRequestBody.toString());
            }

            System.out.println("Elasticsearch sync task completed. Total documents synced: " + count);

        } catch (Exception e) {
            System.err.println("Error during Elasticsearch sync task:");
            e.printStackTrace();
        }
    }

    private void sendBulkRequest(RestClient restClient, String bulkData) throws Exception {
        Request request = new Request("POST", "/_bulk");
        // Bulk API requires x-ndjson
        HttpEntity entity = new StringEntity(bulkData, ContentType.create("application/x-ndjson", "UTF-8"));
        request.setEntity(entity);

        Response response = restClient.performRequest(request);
        int statusCode = response.getStatusLine().getStatusCode();
        if (statusCode != 200 && statusCode != 201) {
            System.err.println("Failed to execute bulk request. Status code: " + statusCode);
        }
    }
}
