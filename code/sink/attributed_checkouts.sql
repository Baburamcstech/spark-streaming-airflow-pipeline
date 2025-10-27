-- Create attributed_checkouts table
CREATE TABLE attributed_checkouts (
    checkout_id VARCHAR(255),
    user_name VARCHAR(255),
    click_id VARCHAR(255),
    product_id VARCHAR(255),
    payment_method VARCHAR(255),
    total_amount DECIMAL(5,2),
    shipping_address VARCHAR(255),
    billing_address VARCHAR(255),
    user_agent VARCHAR(255),
    ip_address VARCHAR(255),
    checkout_time DATETIME,
    click_time DATETIME
);

