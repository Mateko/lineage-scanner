import axios from "axios";
import { Pool } from "pg";
import * as fs from "fs";

const md = axios.create({ baseURL: "https://md.exchange-feed.io" });
const pool = new Pool({ connectionString: "postgres://md_writer@ts-db:5432/ticks" });

export async function captureQuotes(symbol: string): Promise<void> {
  const quotes = await axios.get(`https://md.exchange-feed.io/v1/quotes/${symbol}`);
  await pool.query("INSERT INTO ticks.quotes (symbol, bid, ask) SELECT symbol, bid, ask FROM ticks.quotes_stage");
  fs.writeFileSync(`./snapshots/${symbol}.json`, JSON.stringify(quotes.data));
  await fetch("/internal/api/quotes", { method: "POST", body: JSON.stringify(quotes.data) });
}
