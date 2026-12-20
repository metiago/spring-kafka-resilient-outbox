package com.example.main.model;

public final class ShopStatus {

    public static final String PENDING = "PENDING";
    public static final String SUCCESS = "SUCCESS";
    public static final String ERROR = "ERROR";

    private ShopStatus() {}

    public static boolean isTerminal(String status) {
        return SUCCESS.equals(status) || ERROR.equals(status);
    }
}
