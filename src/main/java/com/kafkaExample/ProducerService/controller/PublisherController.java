package com.kafkaExample.ProducerService.controller;

import com.kafkaExample.ProducerService.Service.SenderService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

@RestController()
@RequestMapping("/publish")
public class PublisherController {

    @Autowired
    SenderService senderService;

    @PostMapping()
    public void sendMessage(@RequestBody String message){
        senderService.sendMessage(message);
    }
}
