locals {
  account = data.aws_caller_identity.current.account_id

  lake_bucket_arn = "arn:aws:s3:::${module.naming["pipeline"].lake_bucket}"

  # Bucket and key prefix of this commit's job artifact, without a scheme. The script, the staged
  # files and the task role's read grant are all built from it, so they cannot point apart.
  artifact_prefix = "${module.naming["pipeline"].ops_bucket}/artifacts/${local.spec.name}/${var.artifact_sha}"

  # Each declared table's key prefix in the lake bucket. Iceberg's GlueCatalog places a table
  # created with no location at its database's location followed by the table name, and
  # lakeworks-platform-core locates each database at its warehouse prefix.
  table_prefix = {
    for t in setunion(local.reads, local.writes) :
    t => "${module.naming[split(".", t)[0]].warehouse_prefix}/${split(".", t)[1]}"
  }
}
