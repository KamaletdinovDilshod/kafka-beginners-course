package io.kafka.demo.wikimedia;

import com.launchdarkly.eventsource.MessageEvent;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class WikimediaChangeHandler implements BackgroundEventHandler {

    private final KafkaProducer<String, String> kafkaProducer;
    private final String topic;

    private static final Logger log = LoggerFactory.getLogger(WikimediaChangeHandler.class.getSimpleName());

    public WikimediaChangeHandler(KafkaProducer<String, String> kafkaProducer, String topic) {
        this.kafkaProducer = kafkaProducer;
        this.topic = topic;
    }

    @Override
    public void onOpen() {
        log.info("Wikimedia stream opened");
    }

    @Override
    public void onClosed() {
        log.info("Wikimedia stream closed");
    }

    @Override
    public void onMessage(String event, MessageEvent messageEvent) {
        String data = messageEvent.getData();
        log.info("Received Wikimedia event: {}", data);

        kafkaProducer.send(new ProducerRecord<>(topic, data), (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send Wikimedia event to Kafka", exception);
            }
        });
    }

    @Override
    public void onComment(String comment) {
        log.debug("Wikimedia stream comment: {}", comment);
    }

    @Override
    public void onError(Throwable t) {
        log.error("Error while reading the Wikimedia stream", t);
    }
}
