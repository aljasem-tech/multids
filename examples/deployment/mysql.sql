CREATE TABLE orders (
    id INT PRIMARY KEY,
    customer VARCHAR(100),
    total DECIMAL(10, 2),
    changed_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    INDEX (changed_at)
);
INSERT INTO orders (id, customer, total) VALUES (1, 'Ada', 10.50), (2, 'Grace', 20.00);
