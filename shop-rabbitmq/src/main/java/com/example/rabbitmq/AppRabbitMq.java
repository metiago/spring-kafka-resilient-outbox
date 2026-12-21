package com.example.rabbitmq;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class AppRabbitMq {

    public static void main(String[] args) {
        SpringApplication.run(AppRabbitMq.class, args);
    }
}
