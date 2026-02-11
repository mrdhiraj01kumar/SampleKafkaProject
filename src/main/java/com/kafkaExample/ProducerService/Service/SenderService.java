package com.kafkaExample.ProducerService.Service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class SenderService {
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Value(value = "${topic-name}")
    private String topicName;
    public void sendMessage(String msg) {
        kafkaTemplate.send(topicName, msg);
    }
}
