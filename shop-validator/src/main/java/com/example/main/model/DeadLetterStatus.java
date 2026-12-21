package com.example.main.model;

public final class DeadLetterStatus {

    public static final String UNRESOLVED = "UNRESOLVED";
    public static final String RETRIED = "RETRIED";
    public static final String DISCARDED = "DISCARDED";

    private DeadLetterStatus() {}
}
