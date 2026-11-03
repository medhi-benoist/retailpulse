-- Modele relationnel minimal RetailPulse (cahier des charges, section 9)

CREATE TABLE IF NOT EXISTS products (
    product_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    category TEXT NOT NULL,
    price NUMERIC(10, 2) NOT NULL,
    stock INTEGER,
    brand TEXT
);
CREATE INDEX IF NOT EXISTS idx_products_category ON products (category);

CREATE TABLE IF NOT EXISTS customers (
    customer_id INTEGER PRIMARY KEY,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    email TEXT UNIQUE,
    city TEXT
);

CREATE TABLE IF NOT EXISTS orders (
    order_id UUID PRIMARY KEY,
    customer_id INTEGER REFERENCES customers (customer_id),
    created_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL,
    total_amount NUMERIC(10, 2) NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders (customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders (created_at);

-- UNIQUE(category, window_start, window_end) sert de cle d'upsert : un rejeu
-- Spark sur la meme fenetre met a jour la ligne au lieu de la dupliquer.
CREATE TABLE IF NOT EXISTS sales_aggregates (
    category TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    order_count INTEGER NOT NULL,
    total_quantity INTEGER NOT NULL,
    total_revenue NUMERIC(12, 2) NOT NULL,
    UNIQUE (category, window_start, window_end)
);
CREATE INDEX IF NOT EXISTS idx_sales_aggregates_window_start ON sales_aggregates (window_start);
CREATE INDEX IF NOT EXISTS idx_sales_aggregates_category ON sales_aggregates (category);
