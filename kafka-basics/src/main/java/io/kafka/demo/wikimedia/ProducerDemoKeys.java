package io.kafka.demo.wikimedia;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


import java.util.Properties;

public class ProducerDemoKeys {

    private static final Logger log = LoggerFactory.getLogger(ProducerDemoKeys.class.getSimpleName());

    static void main() throws InterruptedException {

        log.info("I am Kafka Producer!");

        // create Producer Properties
        Properties properties = new Properties();

        // Connect to the local Kafka broker without authentication.
        properties.setProperty("bootstrap.servers", "127.0.0.1:9092");
        properties.setProperty("security.protocol", "PLAINTEXT");

        // set producer properties
        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer", StringSerializer.class.getName());

        properties.setProperty("batch.size", "400");

        // create the Producer
        KafkaProducer<String, String> producer = new KafkaProducer<>(properties);

        for (int j = 0; j < 2; j++) {
            for (int i = 0; i < 10; i++) {

                String topic = "demo_java";
                String key = "id_" + i;
                String value = "hello world " + i;

                // create a Producer Record
                ProducerRecord<String, String> producerRecord =
                        new ProducerRecord<>(topic, key, value);

                // send data
                producer.send(producerRecord, (metadata, e) -> {

                            if (e == null) {

                                // the record was successfully sent
                                log.info("Key: " + key + " Partition: " + metadata.partition() + " Timestamp: " + metadata.timestamp());
                            } else {
                                log.error("Error while producing", e);
                            }
                        }
                );
            }

            Thread.sleep(500);
        }


        // tell the producer to send all data and block until done --synchronous
        producer.flush();

        // flush and close the producer
        producer.close();
    }
}
