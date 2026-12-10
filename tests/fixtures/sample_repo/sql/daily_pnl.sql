-- Daily P&L by desk
INSERT INTO mart.daily_pnl (trade_date, desk, pnl)
WITH fills AS (
    SELECT trade_date, desk_id, qty * price AS notional
    FROM raw.trades
    WHERE status = 'FILLED'
)
SELECT f.trade_date, d.name, SUM(f.notional) AS pnl
FROM fills f
JOIN ref.desks d ON d.id = f.desk_id
GROUP BY 1, 2;

CREATE OR REPLACE VIEW mart.v_pnl_latest AS
SELECT desk, pnl FROM mart.daily_pnl WHERE trade_date = (SELECT MAX(trade_date) FROM mart.daily_pnl);

COPY INTO raw.trades FROM 's3://vendor-drop/trades/2024/' FILE_FORMAT = (TYPE = CSV);
