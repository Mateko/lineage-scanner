library(DBI)
library(quantmod)

con <- dbConnect(RPostgres::Postgres(), host = "pg.research.internal", dbname = "research")
returns <- dbGetQuery(con, "SELECT trade_date, isin, ret FROM mart.daily_returns")
factors <- read.csv("data/factors/fama_french.csv")
getSymbols("AAPL", src = "yahoo")
write.csv(merge(returns, factors), "output/factor_exposures.csv")
