package io.kafka.demo.opensearch;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.DefaultConnectionKeepAliveStrategy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.common.xcontent.XContentType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class OpenSearchConsumer {

    static Logger log = LoggerFactory.getLogger(OpenSearchConsumer.class.getSimpleName());


    private static final String DEFAULT_OPENSEARCH_URL = "http://localhost:9200";


    public static RestHighLevelClient createOpenSearchClient() {
        String connectionString = System.getenv().getOrDefault("OPENSEARCH_URL", DEFAULT_OPENSEARCH_URL);
        URI connectionUri = URI.create(connectionString);
        String scheme = connectionUri.getScheme() == null ? "http" : connectionUri.getScheme();
        int port = connectionUri.getPort() == -1
                ? ("https".equalsIgnoreCase(scheme) ? 443 : 80)
                : connectionUri.getPort();
        HttpHost host = new HttpHost(connectionUri.getHost(), port, scheme);

        String userInfo = connectionUri.getUserInfo();
        if (userInfo == null || userInfo.isBlank()) {
            return new RestHighLevelClient(RestClient.builder(host));
        }

        String[] credentials = userInfo.split(":", 2);
        if (credentials.length != 2) {
            throw new IllegalArgumentException("OpenSearch URL must contain both a username and password");
        }

        CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(
                AuthScope.ANY,
                new UsernamePasswordCredentials(credentials[0], credentials[1])
        );

        return new RestHighLevelClient(
                RestClient.builder(host)
                        .setHttpClientConfigCallback(httpClientBuilder -> httpClientBuilder
                                .setDefaultCredentialsProvider(credentialsProvider)
                                .setKeepAliveStrategy(new DefaultConnectionKeepAliveStrategy()))
        );
    }

    private static KafkaConsumer<String, String> createKafkaConsumer() {
        String groupId = "consumer-opensearch-demo";

        // create consumer properties
        Properties properties = new Properties();

        // Connect to the local Kafka broker without authentication.
        properties.setProperty("bootstrap.servers", "127.0.0.1:9092");
        properties.setProperty("security.protocol", "PLAINTEXT");

        // create consumer configs
        properties.setProperty("key.deserializer", StringDeserializer.class.getName());
        properties.setProperty("value.deserializer", StringDeserializer.class.getName());
        properties.setProperty("group.id", groupId);
        properties.setProperty("auto.offset.reset", "latest");
        properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        //create a consumer
        return new KafkaConsumer<>(properties);

    }

    private static String normalizeDocument(String document) {
        JsonObject jsonDocument = JsonParser.parseString(document).getAsJsonObject();
        JsonElement logParams = jsonDocument.get("log_params");

        // OpenSearch cannot map the same field as both an object and a scalar.
        if (logParams != null && !logParams.isJsonObject()) {
            jsonDocument.remove("log_params");
        }

        return jsonDocument.toString();
    }

    private static String extractId(String json) {

        //gson library
        return JsonParser.parseString(json)
                .getAsJsonObject()
                .get("meta")
                .getAsJsonObject()
                .get("id")
                .getAsString();
    }

    static void main(String[] args) throws IOException {
        // first create an OpenSearch Client
        RestHighLevelClient openSearchClient = createOpenSearchClient();

        // create our Kafka Client
        KafkaConsumer<String, String> consumer = createKafkaConsumer();

        final Thread mainThread = Thread.currentThread();

        // adding the shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread() {
            public void run() {
                log.info("Detected a shutdown, let's exit by calling consumer.wakeup()...");
                consumer.wakeup();

                // join the main thread to allow the execution of the code in the main thread
                try {
                    mainThread.join();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });

        // we need to create the index an OpenSearch if it doesn't exist already

        try (openSearchClient; consumer) {

            boolean indexExists = openSearchClient.indices().exists(new GetIndexRequest("wikimedia"), RequestOptions.DEFAULT);

            if (!indexExists) {
                CreateIndexRequest request = new CreateIndexRequest("wikimedia");
                openSearchClient.indices().create(request, RequestOptions.DEFAULT);
                log.info("The Wikimedia Index has been created!");
            } else {
                log.info("The Wikimedia Index already exists");
            }

            //we subscribe the consumer
            consumer.subscribe(Collections.singleton("wikimedia.recentchange"));

            while (true) {

                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(3000));

                int recordCount = records.count();
                log.info("Received " + recordCount + " record(s)");

                BulkRequest bulkRequest = new BulkRequest();

                for (ConsumerRecord<String, String> record : records) {
                    // send the record into OpenSearch


                    // strategy 1

                    // define an ID using Kafka Record coordinates
//                    String id = record.topic() + "_" + record.partition() + "_" + record.offset();
//                    log.info("This is ID: " + id);

                    try {

                        // strategy 2
                        // we extract the ID from the JSON value
                        String recordId = extractId(record.value());

                        IndexRequest indexRequest = new IndexRequest("wikimedia")
                                .source(normalizeDocument(record.value()), XContentType.JSON)
                                .id(recordId);

//                        IndexResponse response = openSearchClient.index(indexRequest, RequestOptions.DEFAULT);

//                        log.info(response.getId());

                        bulkRequest.add(indexRequest);
                    } catch (Exception e) {

                    }
                }

                if (bulkRequest.numberOfActions() > 0) {

                    BulkResponse bulkResponse = openSearchClient.bulk(bulkRequest, RequestOptions.DEFAULT);

                    log.info("Inserted " + bulkResponse.getItems().length + " record(s).");

                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }

                    // commit offsets after the batch is consumer
                    consumer.commitSync();
                    log.info("Offsets have been commited!");
                }
            }
        } catch (WakeupException e) {
            log.info("Consumer is starting to shut down");
        } catch (Exception e) {
            log.error("Unexpected exception in the consumer", e);
        } finally {
            consumer.close(); // close the consumer, this will also commit offsets
            openSearchClient.close();
            log.info("The consumer is now gracefully shut down");
        }
    }
}
