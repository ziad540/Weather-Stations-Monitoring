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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class ElasticsearchSyncTask implements Runnable {

    private final String parquetBasePath;
    private final String esHostName;
    private final int esPort;
    private long maxTimestamp = 0;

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
        // get the max timestamp from ES to only sync new data
        try {
            this.maxTimestamp = getMaxTimestampFromES(
                    RestClient.builder(new HttpHost(esHostName, esPort, "http")).build());
        } catch (Exception e) {
            e.printStackTrace();
        }

        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:"); RestClient restClient = RestClient.builder(new HttpHost(esHostName, esPort, "http")).build()) {

            Statement stmt = connection.createStatement();

            ResultSet rs;
            try {

                String exportSQL = "SELECT * FROM read_parquet('" + parquetBasePath + "/**/*.parquet', hive_partitioning=true) WHERE timestamp > " + maxTimestamp;

                rs = stmt.executeQuery(exportSQL);
                System.out.println(rs.getMetaData().getColumnCount() + " columns found in Parquet files.");
                System.out.println("result from sql :" + rs);
            } catch (Exception e) {
                System.out.println("No parquet files found or error reading them: " + e.getMessage());
                return;
            }

            StringBuilder bulkRequestBody = new StringBuilder();
            int count = 0;

            while (rs.next()) {
                long s_no = rs.getLong("s_no");
                long stationId = rs.getLong("station_id");
                long timestamp = rs.getLong("timestamp");
                double temperature = rs.getDouble("temperature");
                String batteryStatus = rs.getString("battery_status");
                double humidity = rs.getDouble("humidity");
                int year = rs.getInt("year");
                int month = rs.getInt("month");
                int day = rs.getInt("day");

                String uniqueId = stationId + "_" + s_no + "_" + timestamp;

                String actionMetaData = String
                        .format("{ \"index\" : { \"_index\" : \"weather_data\", \"_id\" : \"%s\" } }%n", uniqueId);

                String document = String.format(
                        "{ \"s_no\": %d, \"station_id\": %d, \"timestamp\": %d, \"temperature\": %f, \"battery_status\": \"%s\", \"humidity\": %f, \"year\": %d, \"month\": %d, \"day\": %d }%n",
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

    /*
     * private long getMaxTimestampFromES(RestClient restClient) throws Exception {
     * Request request = new Request("GET", "/weather_data/_search");
     * String query =
     * "{ \"size\": 0, \"aggs\": { \"max_timestamp\": { \"max\": { \"field\": \"timestamp\" } } } }"
     * ;
     * HttpEntity entity = new StringEntity(query, ContentType.APPLICATION_JSON);
     * request.setEntity(entity);
     * 
     * Response response = restClient.performRequest(request);
     * int statusCode = response.getStatusLine().getStatusCode();
     * if (statusCode == 200) {
     * String responseBody = new
     * String(response.getEntity().getContent().readAllBytes());
     * // Parse the response to extract max timestamp
     * // This is a simplified parsing logic; in production, consider using a JSON
     * library
     * String marker = "\"value\":";
     * int index = responseBody.indexOf(marker);
     * if (index != -1) {
     * int start = index + marker.length();
     * int end = responseBody.indexOf(",", start);
     * if (end == -1) {
     * end = responseBody.indexOf("}", start);
     * }
     * return Long.parseLong(responseBody.substring(start, end).trim());
     * }
     * } else {
     * System.err.println("Failed to get max timestamp from ES. Status code: " +
     * statusCode);
     * }
     * return 0;
     * }
     */
    private long getMaxTimestampFromES(RestClient restClient) throws Exception {
        Request request = new Request("GET", "/weather_data/_search");
        String query = "{ \"size\": 0, \"aggs\": { \"max_timestamp\": { \"max\": { \"field\": \"timestamp\" } } } }";
        HttpEntity entity = new StringEntity(query, ContentType.APPLICATION_JSON);
        request.setEntity(entity);

        try {
            Response response = restClient.performRequest(request);
            int statusCode = response.getStatusLine().getStatusCode();

            if (statusCode == 200) {
                ObjectMapper mapper = new ObjectMapper();
                JsonNode root = mapper.readTree(response.getEntity().getContent());

                JsonNode valueNode = root.path("aggregations")
                        .path("max_timestamp")
                        .path("value");

                if (valueNode.isNull() || valueNode.isMissingNode()) {
                    System.out.println("Elasticsearch index is empty. Starting watermark from 0.");
                    return 0;
                }

                return valueNode.asLong();
            } else {
                System.err.println("Failed to get max timestamp from ES. Status code: " + statusCode);
            }
        } catch (Exception e) {
            System.err.println("Error querying high-watermark from ES: " + e.getMessage());
        }
        return 0;
    }
}
