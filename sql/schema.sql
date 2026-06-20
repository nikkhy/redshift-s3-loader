-- Star schema for pricing events data warehouse
-- Optimized for Redshift: distribution keys, sort keys, compression

-- =============================================================
-- Dimension: Products
-- =============================================================
CREATE TABLE IF NOT EXISTS dim_product (
    product_id      VARCHAR(64)   NOT NULL ENCODE zstd,
    asin            VARCHAR(10)   NOT NULL ENCODE zstd,
    product_title   VARCHAR(512)  ENCODE zstd,
    category        VARCHAR(128)  ENCODE zstd,
    subcategory     VARCHAR(128)  ENCODE zstd,
    brand           VARCHAR(256)  ENCODE zstd,
    is_active       BOOLEAN       DEFAULT TRUE,
    created_at      TIMESTAMP     DEFAULT GETDATE(),
    updated_at      TIMESTAMP     DEFAULT GETDATE(),
    PRIMARY KEY (product_id)
)
DISTSTYLE KEY
DISTKEY (product_id)
SORTKEY (category, asin);

-- =============================================================
-- Dimension: Marketplace
-- =============================================================
CREATE TABLE IF NOT EXISTS dim_marketplace (
    marketplace_id  INTEGER       NOT NULL ENCODE az64,
    marketplace     VARCHAR(16)   NOT NULL ENCODE zstd,  -- e.g., US, UK, DE
    region          VARCHAR(32)   ENCODE zstd,
    currency_code   VARCHAR(3)    ENCODE zstd,
    PRIMARY KEY (marketplace_id)
)
DISTSTYLE ALL;  -- small table, replicate to all nodes for fast joins

-- =============================================================
-- Dimension: Seller
-- =============================================================
CREATE TABLE IF NOT EXISTS dim_seller (
    seller_id       VARCHAR(64)   NOT NULL ENCODE zstd,
    seller_name     VARCHAR(256)  ENCODE zstd,
    seller_type     VARCHAR(32)   ENCODE zstd,  -- 1P, 3P
    is_active       BOOLEAN       DEFAULT TRUE,
    PRIMARY KEY (seller_id)
)
DISTSTYLE KEY
DISTKEY (seller_id)
SORTKEY (seller_type);

-- =============================================================
-- Fact: Pricing Events
-- =============================================================
CREATE TABLE IF NOT EXISTS fact_pricing_events (
    event_id        VARCHAR(64)   NOT NULL ENCODE zstd,
    event_date      DATE          NOT NULL ENCODE az64,
    event_timestamp TIMESTAMP     NOT NULL ENCODE az64,
    product_id      VARCHAR(64)   NOT NULL ENCODE zstd,
    marketplace_id  INTEGER       NOT NULL ENCODE az64,
    seller_id       VARCHAR(64)   NOT NULL ENCODE zstd,
    event_type      VARCHAR(32)   NOT NULL ENCODE zstd,  -- price_change, competitor_match, algo_recommendation
    old_price       DECIMAL(12,2) ENCODE az64,
    new_price       DECIMAL(12,2) ENCODE az64,
    competitor_price DECIMAL(12,2) ENCODE az64,
    algo_confidence DECIMAL(5,4)  ENCODE az64,
    price_source    VARCHAR(32)   ENCODE zstd,  -- algorithm, manual_override, rule_based
    PRIMARY KEY (event_id)
)
DISTSTYLE KEY
DISTKEY (product_id)       -- co-locate with dim_product for fast joins
COMPOUND SORTKEY (event_date, marketplace_id, product_id);  -- optimized for date-range + marketplace queries
