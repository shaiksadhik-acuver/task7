package com.sadhik.payment_service;

public class PaymentFailedException extends RuntimeException {

    public PaymentFailedException(String message) {
        super(message);

    }
}
