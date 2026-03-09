-- ─────────────────────────────────────────────────────────────
-- SUPPLY CHAIN PLATFORM - Initialisation de la base de données
-- ─────────────────────────────────────────────────────────────

-- Création des schémas (couches Bronze / Silver / Gold)
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ml;

-- ─────────────────────────────────────────────────────────────
-- BRONZE LAYER (données brutes, non transformées)
-- ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS bronze.raw_orders (
    id              SERIAL PRIMARY KEY,
    order_id        VARCHAR(100),
    sku             VARCHAR(50),
    product_name    VARCHAR(200),
    quantity        INTEGER,
    unit_price      DECIMAL(10, 2),
    status          VARCHAR(50),
    supplier        VARCHAR(200),
    destination     VARCHAR(100),
    warehouse       VARCHAR(100),
    created_at      TIMESTAMP,
    eta             TIMESTAMP,
    ingested_at     TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.raw_stock_events (
    id              SERIAL PRIMARY KEY,
    event_id        VARCHAR(100),
    sku             VARCHAR(50),
    stock_level     INTEGER,
    warehouse       VARCHAR(100),
    event_type      VARCHAR(50),
    event_timestamp TIMESTAMP,
    ingested_at     TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.raw_shipments (
    id              SERIAL PRIMARY KEY,
    shipment_id     VARCHAR(100),
    order_id        VARCHAR(100),
    carrier         VARCHAR(100),
    tracking_number VARCHAR(100),
    origin          VARCHAR(100),
    destination     VARCHAR(100),
    status          VARCHAR(50),
    shipped_at      TIMESTAMP,
    delivered_at    TIMESTAMP,
    ingested_at     TIMESTAMP DEFAULT NOW()
);

-- ─────────────────────────────────────────────────────────────
-- SILVER LAYER (données nettoyées et enrichies)
-- ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS silver.orders (
    order_id        VARCHAR(100) PRIMARY KEY,
    sku             VARCHAR(50)  NOT NULL,
    product_name    VARCHAR(200),
    quantity        INTEGER,
    unit_price      DECIMAL(10, 2),
    total_amount    DECIMAL(10, 2),
    status          VARCHAR(50),
    supplier        VARCHAR(200),
    destination     VARCHAR(100),
    warehouse       VARCHAR(100),
    is_delayed      BOOLEAN DEFAULT FALSE,
    delay_days      INTEGER DEFAULT 0,
    created_at      TIMESTAMP,
    eta             TIMESTAMP,
    updated_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver.stock_levels (
    id              SERIAL PRIMARY KEY,
    sku             VARCHAR(50)  NOT NULL,
    warehouse       VARCHAR(100) NOT NULL,
    stock_level     INTEGER,
    min_threshold   INTEGER DEFAULT 20,
    is_low_stock    BOOLEAN DEFAULT FALSE,
    is_out_of_stock BOOLEAN DEFAULT FALSE,
    recorded_at     TIMESTAMP,
    updated_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver.delayed_orders (
    id              SERIAL PRIMARY KEY,
    window_start    TIMESTAMP,
    window_end      TIMESTAMP,
    supplier        VARCHAR(200),
    delayed_count   INTEGER,
    computed_at     TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver.supplier_performance (
    id              SERIAL PRIMARY KEY,
    supplier        VARCHAR(200),
    period_date     DATE,
    total_orders    INTEGER DEFAULT 0,
    delayed_orders  INTEGER DEFAULT 0,
    on_time_rate    DECIMAL(5, 2),
    avg_delay_days  DECIMAL(5, 2),
    computed_at     TIMESTAMP DEFAULT NOW()
);

-- ─────────────────────────────────────────────────────────────
-- GOLD LAYER (métriques prêtes pour le dashboard)
-- ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS gold.kpi_daily (
    id              SERIAL PRIMARY KEY,
    kpi_date        DATE NOT NULL,
    total_orders    INTEGER DEFAULT 0,
    delayed_orders  INTEGER DEFAULT 0,
    otd_rate        DECIMAL(5, 2),   -- On-Time Delivery rate
    avg_lead_time   DECIMAL(5, 2),   -- jours
    total_stock_value DECIMAL(12, 2),
    low_stock_skus  INTEGER DEFAULT 0,
    rupture_skus    INTEGER DEFAULT 0,
    computed_at     TIMESTAMP DEFAULT NOW(),
    UNIQUE(kpi_date)
);

CREATE TABLE IF NOT EXISTS gold.stock_forecast (
    id              SERIAL PRIMARY KEY,
    sku             VARCHAR(50)  NOT NULL,
    warehouse       VARCHAR(100),
    forecast_date   DATE NOT NULL,
    predicted_sales INTEGER,
    current_stock   INTEGER,
    days_until_rupture INTEGER,
    alert_level     VARCHAR(20),  -- 'OK', 'WARNING', 'CRITICAL'
    computed_at     TIMESTAMP DEFAULT NOW(),
    UNIQUE(sku, warehouse, forecast_date)
);

CREATE TABLE IF NOT EXISTS gold.top_delayed_suppliers (
    id              SERIAL PRIMARY KEY,
    period_date     DATE,
    supplier        VARCHAR(200),
    delayed_orders  INTEGER,
    delay_rank      INTEGER,
    computed_at     TIMESTAMP DEFAULT NOW()
);

-- ─────────────────────────────────────────────────────────────
-- ML LAYER (features et prédictions)
-- ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS ml.sales_features (
    id              SERIAL PRIMARY KEY,
    sku             VARCHAR(50)  NOT NULL,
    feature_date    DATE NOT NULL,
    daily_sales     INTEGER,
    lag_7           DECIMAL(8, 2),
    lag_14          DECIMAL(8, 2),
    lag_30          DECIMAL(8, 2),
    rolling_7_mean  DECIMAL(8, 2),
    rolling_14_mean DECIMAL(8, 2),
    rolling_30_mean DECIMAL(8, 2),
    day_of_week     INTEGER,
    month           INTEGER,
    is_weekend      BOOLEAN,
    avg_stock       DECIMAL(8, 2),
    created_at      TIMESTAMP DEFAULT NOW(),
    UNIQUE(sku, feature_date)
);

CREATE TABLE IF NOT EXISTS ml.predictions (
    id              SERIAL PRIMARY KEY,
    sku             VARCHAR(50)  NOT NULL,
    warehouse       VARCHAR(100),
    prediction_date DATE NOT NULL,
    horizon_days    INTEGER,
    predicted_qty   DECIMAL(8, 2),
    model_version   VARCHAR(50),
    created_at      TIMESTAMP DEFAULT NOW()
);

-- ─────────────────────────────────────────────────────────────
-- INDEX POUR LES PERFORMANCES
-- ─────────────────────────────────────────────────────────────

CREATE INDEX IF NOT EXISTS idx_raw_orders_sku       ON bronze.raw_orders(sku);
CREATE INDEX IF NOT EXISTS idx_raw_orders_created   ON bronze.raw_orders(created_at);
CREATE INDEX IF NOT EXISTS idx_raw_stock_sku        ON bronze.raw_stock_events(sku);
CREATE INDEX IF NOT EXISTS idx_silver_orders_sku    ON silver.orders(sku);
CREATE INDEX IF NOT EXISTS idx_silver_orders_status ON silver.orders(status);
CREATE INDEX IF NOT EXISTS idx_stock_levels_sku     ON silver.stock_levels(sku);
CREATE INDEX IF NOT EXISTS idx_kpi_daily_date       ON gold.kpi_daily(kpi_date);
CREATE INDEX IF NOT EXISTS idx_forecast_sku_date    ON gold.stock_forecast(sku, forecast_date);

-- ─────────────────────────────────────────────────────────────
-- DONNÉES DE RÉFÉRENCE
-- ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS bronze.products (
    sku             VARCHAR(50)  PRIMARY KEY,
    name            VARCHAR(200) NOT NULL,
    category        VARCHAR(100),
    unit_price      DECIMAL(10, 2),
    min_stock       INTEGER DEFAULT 20,
    reorder_point   INTEGER DEFAULT 50,
    lead_time_days  INTEGER DEFAULT 7
);

INSERT INTO bronze.products (sku, name, category, unit_price, min_stock, reorder_point, lead_time_days) VALUES
    ('PROD-001', 'Chaussure Nike Air Max 42',     'Chaussures',   89.99,  20, 50, 8),
    ('PROD-002', 'T-shirt Adidas Originals L',    'Vetements',    29.99,  30, 80, 5),
    ('PROD-003', 'Veste The North Face M',        'Vetements',   149.99,  15, 40, 10),
    ('PROD-004', 'Casquette New Era 59FIFTY',     'Accessoires',  34.99,  25, 60, 6),
    ('PROD-005', 'Sac a dos Eastpak 30L',         'Accessoires',  59.99,  20, 45, 7),
    ('PROD-006', 'Montre Casio G-Shock',          'Montres',      79.99,  10, 30, 12),
    ('PROD-007', 'Ecouteurs Sony WH-1000XM5',     'Electronique',299.99,  8,  20, 14),
    ('PROD-008', 'Livre Clean Code',              'Livres',       39.99,  15, 35, 4),
    ('PROD-009', 'Bouteille Thermos 1L',          'Cuisine',      24.99,  30, 70, 5),
    ('PROD-010', 'Tapis de yoga 6mm',             'Sport',        19.99,  20, 50, 6)
ON CONFLICT (sku) DO NOTHING;

-- Message de confirmation
DO $$ BEGIN
  RAISE NOTICE '✅ Base de données supply_chain initialisée avec succès';
  RAISE NOTICE '   Schémas créés: bronze, silver, gold, ml';
  RAISE NOTICE '   Tables créées: 13 tables';
  RAISE NOTICE '   Produits insérés: 10 SKUs de référence';
END $$;
