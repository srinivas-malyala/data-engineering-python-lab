-- Accounts imported from data/accounts.csv.
CREATE TABLE IF NOT EXISTS account (
    customer_id INTEGER PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    address_1 VARCHAR(255) NOT NULL,
    address_2 VARCHAR(255),
    city VARCHAR(100) NOT NULL,
    state VARCHAR(100) NOT NULL,
    zip_code VARCHAR(10) NOT NULL,
    join_date DATE NOT NULL,
    CONSTRAINT ck_account_customer_id_positive CHECK (customer_id > 0),
    CONSTRAINT ck_account_zip_code
        CHECK (zip_code ~ '^[0-9]{5}(-[0-9]{4})?$')
);

CREATE INDEX IF NOT EXISTS idx_account_name
    ON account (last_name, first_name);
CREATE INDEX IF NOT EXISTS idx_account_zip_code
    ON account (zip_code);

-- Products imported from data/products.csv.
CREATE TABLE IF NOT EXISTS product (
    product_id INTEGER PRIMARY KEY,
    product_code VARCHAR(20) NOT NULL UNIQUE,
    product_description VARCHAR(255) NOT NULL,
    CONSTRAINT ck_product_id_positive CHECK (product_id > 0)
);

CREATE INDEX IF NOT EXISTS idx_product_description
    ON product (product_description);

-- Transactions imported from data/transactions.csv.
-- product_code and product_description are retained as transaction snapshots;
-- product_id is the authoritative foreign key to the product table.
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id VARCHAR(64) PRIMARY KEY,
    transaction_date DATE NOT NULL,
    product_id INTEGER NOT NULL,
    product_code VARCHAR(20) NOT NULL,
    product_description VARCHAR(255) NOT NULL,
    quantity INTEGER NOT NULL,
    account_id INTEGER NOT NULL,
    CONSTRAINT ck_transactions_quantity_positive CHECK (quantity > 0),
    CONSTRAINT fk_transactions_product
        FOREIGN KEY (product_id)
        REFERENCES product (product_id)
        ON UPDATE CASCADE
        ON DELETE RESTRICT,
    CONSTRAINT fk_transactions_account
        FOREIGN KEY (account_id)
        REFERENCES account (customer_id)
        ON UPDATE CASCADE
        ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_transactions_product_id
    ON transactions (product_id);
CREATE INDEX IF NOT EXISTS idx_transactions_account_id
    ON transactions (account_id);
CREATE INDEX IF NOT EXISTS idx_transactions_date
    ON transactions (transaction_date);
