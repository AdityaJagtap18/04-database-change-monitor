-- Initialize the customers table and logical replication publication for Debezium CDC

CREATE TABLE IF NOT EXISTS public.customers (
    customer_id VARCHAR(20) PRIMARY KEY,
    first_name  VARCHAR(100) NOT NULL,
    last_name   VARCHAR(100) NOT NULL,
    email       VARCHAR(255) NOT NULL,
    phone       VARCHAR(50)  NOT NULL,
    city        VARCHAR(100) NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Ensure PostgreSQL WAL includes full row images in 'before' for UPDATE and DELETE events
ALTER TABLE public.customers REPLICA IDENTITY FULL;

-- Create publication idempotently for Debezium pgoutput plugin
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_publication WHERE pubname = 'cdc_demo_pub'
    ) THEN
        CREATE PUBLICATION cdc_demo_pub FOR TABLE public.customers;
    END IF;
END
$$;
