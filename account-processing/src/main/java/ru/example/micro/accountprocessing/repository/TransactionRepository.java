package ru.example.micro.accountprocessing.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.example.micro.accountprocessing.model.Transaction;

public interface TransactionRepository extends JpaRepository<Transaction, Long> {}
