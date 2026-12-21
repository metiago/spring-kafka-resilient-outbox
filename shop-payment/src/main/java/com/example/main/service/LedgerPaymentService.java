package com.example.main.service;

import com.example.main.dto.ShopDTO;
import com.example.main.dto.ShopItemDTO;
import com.example.main.model.Account;
import com.example.main.model.LedgerDirection;
import com.example.main.model.LedgerEntry;
import com.example.main.model.LedgerTransaction;
import com.example.main.repository.AccountRepository;
import com.example.main.repository.LedgerEntryRepository;
import com.example.main.repository.LedgerTransactionRepository;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class LedgerPaymentService {

    private static final Logger LOGGER = LoggerFactory.getLogger(LedgerPaymentService.class);

    public static final String MERCHANT_ESCROW_ACCOUNT = "MERCHANT_ESCROW";

    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository ledgerTransactionRepository;
    private final LedgerEntryRepository ledgerEntryRepository;

    public LedgerPaymentService(
            AccountRepository accountRepository,
            LedgerTransactionRepository ledgerTransactionRepository,
            LedgerEntryRepository ledgerEntryRepository) {
        this.accountRepository = accountRepository;
        this.ledgerTransactionRepository = ledgerTransactionRepository;
        this.ledgerEntryRepository = ledgerEntryRepository;
    }

    /**
     * Attempts to settle payment for {@code shop} inside the caller's transaction using a Double-Entry Ledger.
     * Involved accounts ({@code buyerIdentifier} and {@code MERCHANT_ESCROW}) are locked via {@code SELECT ... FOR UPDATE}
     * in lexicographical order to prevent deadlocks.
     *
     * @return {@code true} if funds were sufficient and ledger entries were posted; {@code false} if payment failed
     *     due to insufficient funds or invalid/unknown buyer account (balances remain untouched)
     */
    @Transactional
    public boolean settlePayment(ShopDTO shop) {

        String buyerAccountId = shop.buyerIdentifier();
        if (buyerAccountId == null || buyerAccountId.isBlank() || MERCHANT_ESCROW_ACCOUNT.equals(buyerAccountId)) {
            LOGGER.warn("Invalid buyer identifier [{}] for order [{}]", buyerAccountId, shop.identifier());
            return false;
        }

        BigDecimal totalAmount = calculateTotalAmount(shop);
        if (totalAmount == null || totalAmount.compareTo(BigDecimal.ZERO) <= 0) {
            LOGGER.warn("Invalid order total [{}] for order [{}]", totalAmount, shop.identifier());
            return false;
        }

        List<String> sortedAccountIds =
                Stream.of(buyerAccountId, MERCHANT_ESCROW_ACCOUNT).sorted().toList();

        Account first =
                accountRepository.findByIdForUpdate(sortedAccountIds.get(0)).orElse(null);
        Account second =
                accountRepository.findByIdForUpdate(sortedAccountIds.get(1)).orElse(null);

        Account buyer = buyerAccountId.equals(sortedAccountIds.get(0)) ? first : second;
        Account escrow = MERCHANT_ESCROW_ACCOUNT.equals(sortedAccountIds.get(0)) ? first : second;

        if (buyer == null) {
            LOGGER.warn("Buyer account [{}] not found for order [{}]", buyerAccountId, shop.identifier());
            return false;
        }
        if (escrow == null) {
            throw new IllegalStateException("Merchant escrow account [" + MERCHANT_ESCROW_ACCOUNT + "] does not exist");
        }

        if (buyer.getBalance().compareTo(totalAmount) < 0) {
            LOGGER.info(
                    "Insufficient funds for buyer [{}] on order [{}]: balance={}, required={}",
                    buyerAccountId,
                    shop.identifier(),
                    buyer.getBalance(),
                    totalAmount);
            return false;
        }

        buyer.debit(totalAmount);
        escrow.credit(totalAmount);
        accountRepository.save(buyer);
        accountRepository.save(escrow);

        LedgerTransaction transaction = new LedgerTransaction(
                UUID.randomUUID(), shop.eventId(), shop.identifier(), "Payment for order " + shop.identifier());
        ledgerTransactionRepository.saveAndFlush(transaction);

        LedgerEntry debitEntry = new LedgerEntry(
                UUID.randomUUID(),
                transaction.getTransactionId(),
                buyer.getAccountId(),
                LedgerDirection.DEBIT,
                totalAmount);

        LedgerEntry creditEntry = new LedgerEntry(
                UUID.randomUUID(),
                transaction.getTransactionId(),
                escrow.getAccountId(),
                LedgerDirection.CREDIT,
                totalAmount);

        ledgerEntryRepository.saveAll(List.of(debitEntry, creditEntry));

        LOGGER.info(
                "Settled payment of {} for order [{}] (tx={}): {} -> {}",
                totalAmount,
                shop.identifier(),
                transaction.getTransactionId(),
                buyer.getAccountId(),
                escrow.getAccountId());

        return true;
    }

    public static BigDecimal calculateTotalAmount(ShopDTO shop) {
        if (shop == null || shop.items() == null || shop.items().isEmpty()) {
            return null;
        }
        BigDecimal total = BigDecimal.ZERO;
        for (ShopItemDTO item : shop.items()) {
            if (item == null
                    || item.amount() == null
                    || item.amount() <= 0
                    || item.price() == null
                    || item.price() < 0) {
                return null;
            }
            BigDecimal unitPrice = new BigDecimal(Float.toString(item.price()));
            total = total.add(unitPrice.multiply(BigDecimal.valueOf(item.amount())));
        }
        return total.setScale(4, RoundingMode.HALF_UP);
    }
}
