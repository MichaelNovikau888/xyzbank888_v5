package com.bank.notification.service;

import jakarta.enterprise.context.ApplicationScoped;

@ApplicationScoped
public class ClientService {

    public String getClientEmail(String clientId) {
        // В реальном коде: REST-вызов к profile-service или запрос в БД
        return  "novikovmm1981@gmail.com";
    }
}