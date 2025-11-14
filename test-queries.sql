-- Test queries to demonstrate CDC

-- ===========================================
-- INSERT Operations
-- ===========================================

-- Add new customers
INSERT INTO customers (name, email) VALUES
    ('Alice Williams', 'alice@example.com'),
    ('Charlie Brown', 'charlie@example.com'),
    ('Diana Prince', 'diana@example.com');

-- Add new orders
INSERT INTO orders (customer_id, total_amount, status) VALUES
    (1, 450.00, 'pending'),
    (2, 125.75, 'processing');

-- Add order items
INSERT INTO order_items (order_id, product_name, quantity, price) VALUES
    (4, 'Product E', 3, 150.00),
    (5, 'Product F', 5, 25.15);

-- ===========================================
-- UPDATE Operations
-- ===========================================

-- Update customer information
UPDATE customers 
SET name = 'John Doe - VIP Customer',
    email = 'john.doe.vip@example.com'
WHERE id = 1;

-- Update order status
UPDATE orders 
SET status = 'shipped'
WHERE id = 1;

-- Bulk update
UPDATE orders 
SET status = 'completed'
WHERE status = 'pending';

-- ===========================================
-- DELETE Operations
-- ===========================================

-- Delete specific order items
DELETE FROM order_items WHERE id = 1;

-- Delete an order (cascade delete items first if needed)
DELETE FROM orders WHERE id = 3;

-- ===========================================
-- Complex Transactions
-- ===========================================

-- Create a complete order in a transaction
BEGIN;

-- Insert customer
INSERT INTO customers (name, email) 
VALUES ('Eva Green', 'eva@example.com')
RETURNING id;

-- Assuming the returned id is 7, insert order
INSERT INTO orders (customer_id, total_amount, status) 
VALUES (7, 500.00, 'pending')
RETURNING id;

-- Assuming order id is 6, insert items
INSERT INTO order_items (order_id, product_name, quantity, price) VALUES
    (6, 'Product G', 2, 100.00),
    (6, 'Product H', 1, 300.00);

COMMIT;

-- ===========================================
-- Queries to Check Current State
-- ===========================================

-- View all customers
SELECT * FROM customers ORDER BY id;

-- View all orders with customer names
SELECT o.id, c.name as customer_name, o.total_amount, o.status, o.created_at
FROM orders o
JOIN customers c ON o.customer_id = c.id
ORDER BY o.id;

-- View order items with details
SELECT oi.id, o.id as order_id, c.name as customer, 
       oi.product_name, oi.quantity, oi.price
FROM order_items oi
JOIN orders o ON oi.order_id = o.id
JOIN customers c ON o.customer_id = c.id
ORDER BY oi.id;

-- ===========================================
-- Cleanup Queries (use with caution)
-- ===========================================

-- Truncate all tables (this will generate DELETE events)
-- TRUNCATE TABLE order_items, orders, customers RESTART IDENTITY CASCADE;

-- Reset sequences
-- ALTER SEQUENCE customers_id_seq RESTART WITH 1;
-- ALTER SEQUENCE orders_id_seq RESTART WITH 1;
-- ALTER SEQUENCE order_items_id_seq RESTART WITH 1;
