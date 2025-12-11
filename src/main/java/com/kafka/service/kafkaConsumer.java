package com.kafka.service;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class kafkaConsumer {

    //@KafkaListener automatically subscribes this method to a Kafka topic.
    @KafkaListener(topics = "f3")

    //Every time a new message arrives, the consume() method is triggered.
    public void consume(String message) {
        System.out.println("Message Received: " + message);
    }
}
