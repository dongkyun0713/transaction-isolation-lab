package com.example.txtest.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "account")
public class Account {

    @Id
    private Long id;

    @Column(nullable = false, length = 50)
    private String owner;

    @Column(nullable = false)
    private int balance;

    protected Account() {
    }

    public Account(Long id, String owner, int balance) {
        this.id = id;
        this.owner = owner;
        this.balance = balance;
    }

    public int getBalance() {
        return balance;
    }

    public void changeBalance(int balance) {
        this.balance = balance;
    }
}
