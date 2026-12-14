variable "env" {
  default = "prod"
}

resource "google_bigquery_dataset" "research" {
  dataset_id = "research_${var.env}"
}

resource "google_bigquery_table" "signals" {
  dataset_id = google_bigquery_dataset.research.dataset_id
  table_id   = "signals"
  schema = jsonencode([
    { name = "symbol", type = "STRING" },
    { name = "score", type = "FLOAT64" },
    { name = "as_of", type = "DATE" },
  ])
}

resource "google_bigquery_table" "top_signals" {
  dataset_id = google_bigquery_dataset.research.dataset_id
  table_id   = "top_signals"
  view {
    query = <<-SQL
      SELECT *
      FROM `${google_bigquery_dataset.research.dataset_id}.signals`
      WHERE score > 2
    SQL
    use_legacy_sql = false
  }
}
