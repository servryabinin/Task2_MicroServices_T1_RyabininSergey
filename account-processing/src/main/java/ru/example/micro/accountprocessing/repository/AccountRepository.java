package ru.example.micro.accountprocessing.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.example.micro.accountprocessing.model.Account;

public interface AccountRepository extends JpaRepository<Account, Long> {}
