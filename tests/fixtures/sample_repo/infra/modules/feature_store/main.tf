# A reusable module: one bucket and a Glue table per feature set. Names come from the caller (infra/main.tf).
variable "name" {}

variable "tables" {
  type = map(object({
    format = optional(string, "parquet")
  }))
  default = {}
}

resource "aws_s3_bucket" "store" {
  bucket = "quant-${var.name}"
}

resource "aws_glue_catalog_table" "features" {
  for_each      = var.tables
  database_name = var.name
  name          = each.key
  table_type    = "EXTERNAL_TABLE"

  storage_descriptor {
    location = "s3://${aws_s3_bucket.store.bucket}/${each.key}/"

    columns {
      name = "symbol"
      type = "string"
    }

    columns {
      name = "score"
      type = "double"
    }
  }

  parameters = {
    classification = each.value.format
  }
}

output "bucket" {
  value = aws_s3_bucket.store.bucket
}
