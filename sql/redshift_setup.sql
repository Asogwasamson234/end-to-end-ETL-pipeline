CREATE TABLE IF NOT EXISTS market_prices (
    asset VARCHAR(32) NOT NULL,
    price_usd DECIMAL(18,4) NOT NULL,
    source_updated_at TIMESTAMP NOT NULL,
    extracted_at TIMESTAMP,
    batch_date DATE,
    processing_date DATE,
    PRIMARY KEY (asset, source_updated_at)
);

-- Daily latest price view
CREATE OR REPLACE VIEW latest_market_prices AS
SELECT DISTINCT ON (asset)
    asset,
    price_usd,
    source_updated_at,
    extracted_at
FROM market_prices
ORDER BY asset, source_updated_at DESC;
