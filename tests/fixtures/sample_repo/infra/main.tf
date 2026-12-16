resource "aws_s3_bucket" "lake" {
  bucket = "quant-lake"
}

resource "aws_db_instance" "research" {
  identifier = "research"
  engine     = "postgres"
}

resource "aws_msk_cluster" "events" {
  cluster_name = "quant-events"
}

resource "aws_iam_role" "ignored" {
  name = "not-a-data-source"
}

module "features" {
  source = "./modules/feature_store"
  name   = "features"
  tables = {
    momentum = {}
    carry    = { format = "csv" }
  }
}
