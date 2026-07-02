package com.i2iacademy.kafka.model;

import java.io.Serializable;

/**
 * Simple custom domain object that we will publish to and consume from Kafka.
 * Kept intentionally small for the homework: an "Order" placed in a shop.
 */
public class Order implements Serializable {

    private String orderId;
    private String product;
    private int quantity;
    private double price;

    // Jackson needs a no-args constructor to deserialize JSON back into an object
    public Order() {
    }

    public Order(String orderId, String product, int quantity, double price) {
        this.orderId = orderId;
        this.product = product;
        this.quantity = quantity;
        this.price = price;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getProduct() {
        return product;
    }

    public void setProduct(String product) {
        this.product = product;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }

    public double getPrice() {
        return price;
    }

    public void setPrice(double price) {
        this.price = price;
    }

    @Override
    public String toString() {
        return "Order{" +
                "orderId='" + orderId + '\'' +
                ", product='" + product + '\'' +
                ", quantity=" + quantity +
                ", price=" + price +
                '}';
    }
}
