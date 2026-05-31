package com.example.txtest.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

@Entity
@Table(name = "orders", indexes = @Index(name = "idx_orders_amount", columnList = "amount"))
public class OrderEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private int amount;

    protected OrderEntity() {
    }

    public OrderEntity(int amount) {
        this.amount = amount;
    }

    public int getAmount() {
        return amount;
    }
}
