package com.banking.accountservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountEventConsumer {

    private final AccountService accountService;

    /**
     * Consume transaction completed event from kafka
     * Credits receiver account
     * @param payload
     */
    @KafkaListener(topics = "transaction.completed")
    public void consumerTransactionCompleted(@Payload Map<String, Object> payload){
        try{
            String receiverAccount = (String) payload.get("receiverAccoountNumber");
            BigDecimal amount = new BigDecimal(payload.get("amount").toString());

            log.info("Crediting account: {} amount: {}", receiverAccount, amount);
            accountService.creditBalance(receiverAccount, amount);
        } catch (Exception e){
            log.error("Error crediting account: {}", e.getMessage());

        }
    }

    /**
     * Consume fraud detected event
     * @param payload
     */

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(
            @Payload Map<String, Object> payload
    ){
    
        try{
          String accountNumber = (String) payload.get("accountNumber");
          log.info("Fraud detected - blocking acount: {}", accountNumber);

          accountService.blockAccount(accountNumber);
          return;
        } catch(Exception e){
            log.error("Failed to block account after fraud detection");
        }
    }
}
