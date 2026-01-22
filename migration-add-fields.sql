-- ============================================
-- MIGRATION: Add new fields to test schema registry updates
-- Run this at runtime to test Debezium schema change detection
-- ============================================

-- Add new fields to customers table
ALTER TABLE customers
    ADD COLUMN IF NOT EXISTS phone VARCHAR(20),
    ADD COLUMN IF NOT EXISTS address TEXT,
    ADD COLUMN IF NOT EXISTS city VARCHAR(100),
    ADD COLUMN IF NOT EXISTS country VARCHAR(100);

-- Add new fields to orders table
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS shipping_address TEXT,
    ADD COLUMN IF NOT EXISTS notes TEXT,
    ADD COLUMN IF NOT EXISTS discount_amount DECIMAL(10, 2) DEFAULT 0;

-- Add new fields to order_items table
ALTER TABLE order_items
    ADD COLUMN IF NOT EXISTS discount_percentage DECIMAL(5, 2) DEFAULT 0,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;

-- Update some existing records to populate new fields
UPDATE customers 
SET phone = '+1234567890', 
    address = '123 Main St', 
    city = 'New York', 
    country = 'USA'
WHERE id = 1;

UPDATE customers 
SET phone = '+0987654321', 
    address = '456 Oak Ave', 
    city = 'Los Angeles', 
    country = 'USA'
WHERE id = 2;

UPDATE orders
SET shipping_address = '123 Main St, New York, USA',
    notes = 'Please deliver before 5 PM',
    discount_amount = 10.00
WHERE id = 1;

UPDATE orders
SET shipping_address = '456 Oak Ave, Los Angeles, USA',
    notes = 'Leave at front door',
    discount_amount = 15.50
WHERE id = 2;
