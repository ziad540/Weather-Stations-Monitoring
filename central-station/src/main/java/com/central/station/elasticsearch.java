package com.central.station;

import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;

public class elasticsearch {

    public static void main(String[] args) {
        System.out.println("Elasticsearch client setup placeholder.");
        String esHostName = "localhost"; // Swap to "elasticsearch-service" in K8s
        int esPort = 9200;

        try (RestClient restClient = RestClient.builder(
                new HttpHost(esHostName, esPort, "http")).build()) {
            System.out.println("Elasticsearch client setup complete.");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

}