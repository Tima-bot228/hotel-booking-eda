package com.hotel.payment_service;

import org.springframework.web.bind.annotation.*;

import java.util.List;

@CrossOrigin(origins = "*")
@RestController
@RequestMapping("/api/payments")
public class PaymentController {

    private final PaymentRepository repository;
    private final PaymentService paymentService;

    public PaymentController(PaymentRepository repository, PaymentService paymentService) {
        this.repository = repository;
        this.paymentService = paymentService;
    }

    @GetMapping
    public List<Payment> getAll() {
        return repository.findAll();
    }

    @PostMapping("/{id}/pay")
    public Payment pay(@PathVariable Long id) {
        return paymentService.pay(id);
    }

    @PostMapping("/{id}/fail")
    public Payment fail(@PathVariable Long id,
                        @RequestParam(defaultValue = "Card declined") String reason) {
        return paymentService.fail(id, reason);
    }
}
