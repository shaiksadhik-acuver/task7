package com.sadhik.payment_service.service;


import com.sadhik.order_service.dto.OrderCreatedEvent;
import com.sadhik.payment_service.PaymentFailedException;
import com.sadhik.payment_service.dto.PaymentFailedEvent;
import com.sadhik.payment_service.dto.PaymentProcessedEvent;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.util.Random;
import java.util.UUID;

@Service
public class paymentService {

    private final Random random = new Random();
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public paymentService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }


    @Retryable(
            retryFor = PaymentFailedException.class,
            maxAttempts = 3,
            backoff = @Backoff(delay = 2000)

    )
    @KafkaListener(
            topics = "order-created-topic",
            groupId = "payment-service-group"
//            containerFactory = "avroKafkaListenerContainerFactory"
    )
    public void kafkaOrderListener(ConsumerRecord<String, OrderCreatedEvent> record) {
        OrderCreatedEvent order = record.value();
        try {

            System.out.println("payment process started");

            Thread.sleep(3000);

            if (!random.nextBoolean()) {
                System.out.println("payment failed");
                throw new PaymentFailedException("Payment Error");
            }


            PaymentProcessedEvent processedEvent = PaymentProcessedEvent.newBuilder()
                    .setOrderId(String.valueOf(order.getOrderId()))
                    .setPaymentId(UUID.randomUUID().toString())
                    .setStatus("success")
                    .build();

            System.out.println(
                    "order created captured " +
                            order.getOrderId() + " " +
                            order.getAmount()
            );

            System.out.println("payment successful" + processedEvent.toString());

            kafkaTemplate.send("payment-processed", String.valueOf(order.getOrderId()), processedEvent);


            // for generic record
//    System.out.println(record.get("orderId"));
//    System.out.println(record.get("amount"));

//    System.out.println("order created captured " +  record.toString());

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();

        }

    }


    @Recover
    public void recover(PaymentFailedException ex, ConsumerRecord<String, OrderCreatedEvent> record) {
        OrderCreatedEvent order = record.value();
        System.out.println("i am in the recover function");

        PaymentFailedEvent failedEvent = PaymentFailedEvent.newBuilder()
                .setOrderId(String.valueOf(order.getOrderId()))
                .setReason("due to unexpected")
                .build();


        kafkaTemplate.send("payment-failed", String.valueOf(order.getOrderId()), failedEvent);

    }


}
