"""Market data vendors, research databases and trading/execution APIs.

Datasets get a fixed vendor namespace (``bloomberg://SPX Index``,
``fred://GDP``) so feeds can be inventoried and traced like any other source.
Order-routing calls are modelled as WRITE accesses to an ``orders`` sink.
"""

from __future__ import annotations

from lineage_scanner.analysis.code.rules.catalog._dsl import (
    READ,
    REF,
    WRITE,
    CallRule,
    F,
    K,
    P,
    methods,
    rule,
)

MD = K.MARKET_DATA

VENDOR_RULES: tuple[CallRule, ...] = (
    # --- Bloomberg ---------------------------------------------------------
    rule("bloomberg.xbbg", ("xbbg.blp.*", "*blp.bdh", "*blp.bdp", "*blp.bds", "*blp.bdib", "*blp.bdtick",
         "*blp.beqs", "*blp.earning", "*blp.dividend", "*blp.live", "Rblpapi.bdh", "Rblpapi.bdp",
         "Rblpapi.bds", "bdh", "bdp", "bds", "pdblp.BCon().bdh", "*.bdh", "*.bdib"),
         MD, READ, "{tickers|ticker|securities|0}", namespace="bloomberg", vendor="Bloomberg",
         priority=P.SPECIFIC),
    rule("bloomberg.blpapi_service", methods("getService", "openService", "openServiceAsync"), MD, READ,
         "{0}", namespace="bloomberg", vendor="Bloomberg"),
    rule("bloomberg.session", ("blpapi.Session", "*.blpapi.Session", "pdblp.BCon"), MD, REF,
         "{options|0}", namespace="bloomberg", default="blpapi-session", vendor="Bloomberg",
         priority=P.GENERIC),
    # --- Refinitiv / LSEG --------------------------------------------------
    rule("refinitiv.data", ("refinitiv.data.get_data", "refinitiv.data.get_history", "lseg.data.get_data",
         "lseg.data.get_history", "eikon.get_data", "eikon.get_timeseries", "eikon.get_news_headlines",
         "refinitiv.dataplatform.get_data", "refinitiv.dataplatform.get_historical_price_summaries",
         "ek.get_data", "ek.get_timeseries", "rd.get_data", "rd.get_history", "ld.get_data",
         "ld.get_history"), MD, READ, "{universe|instruments|rics|0}", namespace="refinitiv",
         vendor="LSEG Refinitiv", priority=P.SPECIFIC),
    # --- Public / retail data ----------------------------------------------
    rule("yfinance", ("yfinance.download", "yfinance.Ticker", "yfinance.Tickers", "yf.download",
         "yf.Ticker", "yf.Tickers"), MD, READ, "{tickers|ticker|0}", namespace="yfinance",
         vendor="Yahoo Finance", priority=P.SPECIFIC),
    rule("nasdaq_data_link", ("quandl.get", "quandl.get_table", "nasdaqdatalink.get",
         "nasdaqdatalink.get_table", "Quandl", "Quandl.datatable"), MD, READ,
         "{dataset|datatable_code|code|0}", namespace="nasdaq-data-link", vendor="Nasdaq Data Link",
         priority=P.SPECIFIC),
    rule("fred", ("*red*.get_series*", "fredr", "fredapi.Fred().get_series", "*.get_series_info"), MD, READ,
         "{series_id|0}", namespace="fred", vendor="FRED", priority=P.SPECIFIC),
    rule("pandas_datareader", ("pandas_datareader.data.DataReader", "pandas_datareader.DataReader",
         "*.DataReader", "pdr.DataReader", "web.DataReader"), MD, READ, "{data_source|1}:{name|0}",
         namespace="pandas-datareader", priority=P.SPECIFIC),
    rule("pandas_datareader.helpers", ("pandas_datareader.data.get_data_*", "pdr.get_data_*",
         "pandas_datareader.get_data_*"), MD, READ, "{symbols|0}", namespace="pandas-datareader"),
    rule("alpha_vantage", methods("get_daily", "get_daily_adjusted", "get_intraday", "get_weekly",
         "get_monthly", "get_quote_endpoint", "get_currency_exchange_rate", "get_digital_currency_daily"),
         MD, READ, "{symbol|from_currency|0}", namespace="alpha-vantage", vendor="Alpha Vantage"),
    rule("tiingo", ("*TiingoClient().get_dataframe", "*TiingoClient().get_ticker_price",
         "*tiingo*.get_dataframe", "*.get_ticker_price"), MD, READ, "{tickers|ticker|0}",
         namespace="tiingo", vendor="Tiingo"),
    rule("polygon", ("polygon.RESTClient().*", "*.get_aggs", "*.list_aggs", "*.list_trades",
         "*.list_quotes", "*.get_last_trade", "*.get_daily_open_close_agg", "*.get_snapshot_ticker"),
         MD, READ, "{ticker|0}", namespace="polygon", vendor="Polygon.io"),
    rule("databento", ("*.timeseries.get_range", "*.timeseries.get_range_async", "*.timeseries.stream"),
         MD, READ, "{dataset}/{symbols}", namespace="databento", vendor="Databento", priority=P.SPECIFIC),
    rule("databento.live", ("*.subscribe",), MD, READ, "{dataset}/{symbols}", namespace="databento",
         vendor="Databento", priority=P.SPECIFIC),
    rule("openbb", ("openbb.obb.*", "obb.*"), MD, READ, "{symbol|0}", namespace="openbb", vendor="OpenBB"),
    rule("quantmod", ("getSymbols", "quantmod.getSymbols", "tq_get", "tidyquant.tq_get"), MD, READ,
         "{Symbols|x|0}", namespace="quantmod", languages=("r",)),
    # --- Research databases ------------------------------------------------
    rule("wrds.connection", ("wrds.Connection",), K.DATABASE, REF, "{wrds_username}", namespace="wrds",
         default="wrds", vendor="WRDS"),
    rule("wrds.table", methods("get_table", "get_row_count", "describe_table"), K.TABLE, READ,
         "{library}.{table}", system="wrds", vendor="WRDS", priority=P.SPECIFIC),
    rule("arcticdb.client", ("arcticdb.Arctic", "arctic.Arctic", "*.Arctic"), K.DATABASE, REF,
         "{uri|mongo_host|0}", system="arcticdb", vendor="ArcticDB"),
    rule("arcticdb.library", methods("get_library", "create_library", "initialize_library"),
         K.TABLE, REF, "{name|library|0}", system="arcticdb", filter=F.TABLE),
    rule("kdb.connection", ("pykx.SyncQConnection", "pykx.AsyncQConnection", "pykx.QConnection",
         "qpython.qconnection.QConnection", "*.QConnection", "hopen"), K.DATABASE, REF, "{host|0}",
         system="kdb", vendor="KX kdb+"),
    # --- Backtesting / platforms -------------------------------------------
    rule("quantconnect.subscribe", methods("AddEquity", "AddForex", "AddCrypto", "AddFuture",
         "AddOption", "AddCfd", "AddIndex", "AddData", "add_equity", "add_forex", "add_crypto",
         "add_future", "add_option", "add_cfd", "add_index", "add_data",
         prefixes=("self.", "this.", "algorithm.", "Algorithm.", "")),
         MD, READ, "{ticker|symbol|0}", namespace="quantconnect", vendor="QuantConnect LEAN"),
    rule("backtrader.csv", ("*feeds.GenericCSVData", "*feeds.YahooFinanceCSVData", "*feeds.BacktraderCSVData"),
         K.FILE, READ, "{dataname|0}"),
    rule("backtrader.feed", ("*feeds.YahooFinanceData", "*feeds.IBData", "*feeds.Quandl"), MD, READ,
         "{dataname|0}", namespace="backtrader"),
    rule("zipline.bundle", ("zipline.data.bundles.load", "*.bundles.load"), MD, READ, "{name|0}",
         namespace="zipline"),
)  # fmt: skip

EXECUTION_RULES: tuple[CallRule, ...] = (
    rule("ccxt.market_data", methods("fetch_ohlcv", "fetch_ticker", "fetch_tickers", "fetch_order_book",
         "fetch_trades", "fetch_l2_order_book", "fetch_funding_rate", "watch_ohlcv", "watch_ticker",
         "watch_order_book", "watch_trades", "fetchOHLCV", "fetchTicker", "fetchOrderBook",
         "fetchTrades"), MD, READ, "{symbol|0}", namespace="ccxt", vendor="CCXT"),
    rule("ccxt.orders", methods("create_order", "create_market_order", "create_limit_order",
         "create_market_buy_order", "create_market_sell_order", "create_limit_buy_order",
         "create_limit_sell_order", "cancel_order", "createOrder", "cancelOrder"), MD, WRITE,
         "orders", namespace="ccxt", vendor="CCXT", role="execution"),
    rule("alpaca.data", methods("get_bars", "get_barset", "get_trades", "get_quotes", "get_latest_trade",
         "get_latest_quote", "get_stock_bars", "get_crypto_bars", "get_stock_quotes", "get_stock_trades",
         "get_stock_latest_quote", "get_stock_latest_trade"), MD, READ, "{symbol|symbol_or_symbols|0}",
         namespace="alpaca", default="market-data", vendor="Alpaca"),
    rule("alpaca.orders", ("*.submit_order", "*.replace_order", "*.cancel_order_by_id", "*.close_position"),
         MD, WRITE, "orders", namespace="alpaca", vendor="Alpaca", role="execution"),
    rule("ibkr.connect", ("ib_insync.IB().connect", "ib_async.IB().connect", "*IB().connect",
         "*.connectAsync"), MD, REF, "tws", namespace="ibkr", vendor="Interactive Brokers"),
    rule("ibkr.market_data", methods("reqHistoricalData", "reqMktData", "reqTickByTickData",
         "reqRealTimeBars", "reqMktDepth", "reqHistoricalTicks", "reqFundamentalData"), MD, READ,
         "market-data", namespace="ibkr", vendor="Interactive Brokers"),
    rule("ibkr.orders", methods("placeOrder", "cancelOrder", "bracketOrder"), MD, WRITE, "orders",
         namespace="ibkr", vendor="Interactive Brokers", role="execution"),
    rule("fix.session", ("quickfix.SocketInitiator", "quickfix.SocketAcceptor", "*.SocketInitiator",
         "*.SocketAcceptor", "quickfix.SessionSettings"), MD, REF, "{1|settings|0}", namespace="fix",
         default="fix-session", vendor="QuickFIX"),
    rule("fix.send", ("quickfix.Session.sendToTarget", "*Session.sendToTarget", "*Session.SendToTarget"),
         MD, WRITE, "orders", namespace="fix", role="execution"),
)  # fmt: skip

RULES: tuple[CallRule, ...] = (*VENDOR_RULES, *EXECUTION_RULES)
