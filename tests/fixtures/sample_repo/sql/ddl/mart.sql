-- Warehouse DDL: gives the scanner the schemas it needs to expand SELECT *
CREATE TABLE IF NOT EXISTS mart.daily_pnl (
    trade_date DATE NOT NULL,
    desk       VARCHAR(64) NOT NULL,
    pnl        NUMERIC(18, 2)
);

CREATE OR REPLACE VIEW mart.v_desk_pnl AS
SELECT * FROM mart.daily_pnl WHERE desk IS NOT NULL;
