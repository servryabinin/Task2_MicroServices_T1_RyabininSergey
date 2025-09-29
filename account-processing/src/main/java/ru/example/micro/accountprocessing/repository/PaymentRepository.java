package ru.example.micro.accountprocessing.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.example.micro.accountprocessing.model.Payment;

public interface PaymentRepository extends JpaRepository<Payment, Long> {}
