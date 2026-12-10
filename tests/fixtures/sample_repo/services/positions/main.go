package main

import (
	"database/sql"
	"net/http"
	"os"
)

func main() {
	db, _ := sql.Open("postgres", "host=pos-db port=5432 dbname=positions user=svc password=secret")
	rows, _ := db.Query(`SELECT account, isin, qty FROM pos.positions WHERE as_of = $1`, "2024-01-02")
	_ = rows
	resp, _ := http.Get("https://fx.rates-provider.com/latest?base=USD")
	_ = resp
	f, _ := os.Create("/var/data/positions_snapshot.csv")
	defer f.Close()
	_, _ = svc.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("quant-lake"), Key: aws.String("prices/latest.parquet")})
}
