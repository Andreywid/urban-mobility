INSERT INTO silver.ref_payment_type AS p (payment_type, payment_description, is_valid_payment)
VALUES (1, 'Credit card', true),
       (2, 'Cash', true),
       (3, 'No charge', false),
       (4, 'Dispute', false),
       (5, 'Unknown', false),
       (6, 'Voided trip', false)
ON CONFLICT (payment_type) DO UPDATE
SET payment_description = EXCLUDED.payment_description,
    is_valid_payment = EXCLUDED.is_valid_payment
WHERE p.payment_description <> EXCLUDED.payment_description
   OR p.is_valid_payment <> EXCLUDED.is_valid_payment;
