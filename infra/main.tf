terraform {
  required_version = ">= 1.9"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = module.naming["pipeline"].tags
  }
}

data "aws_caller_identity" "current" {}

# pipeline.yml is the source of truth, read here rather than restated. README.md's section on
# pipeline.yml says why.
locals {
  spec = yamldecode(file("${path.module}/../pipeline.yml"))
  job  = local.spec.jobs[0]

  # `reads` and `writes` carry an {env} placeholder so one spec drives both environments.
  reads  = [for t in local.spec.reads : replace(t, "{env}", var.env)]
  writes = [for t in local.spec.writes : replace(t, "{env}", var.env)]

  # A Glue database name is the table identifier's first segment. Deriving the set this way means
  # a new table in the spec grants access to its database with no other edit.
  read_databases  = toset([for t in local.reads : split(".", t)[0]])
  write_databases = toset([for t in local.writes : split(".", t)[0]])

  # A database's domain and layer are its name's last two segments. The precondition on the task
  # policy checks that the naming module builds the same name back from them.
  database_naming = {
    for db in setunion(local.read_databases, local.write_databases) :
    db => { domain = reverse(split("_", db))[1], layer = reverse(split("_", db))[0] }
  }

  workers = local.job.workers[var.env]

  spec_arguments = merge(
    { for name, value in local.job.arguments : "--${name}" => tostring(value) },
    local.job.iceberg ? { "--datalake-formats" = "iceberg" } : {},
  )
}

# One module block, so the naming module's tag is written once. `pipeline` names this job's own
# resources. Each other instance is keyed by a database the spec names, and gives that database's
# warehouse prefix, which `glue_database` and `warehouse_prefix` return only with a layer.
module "naming" {
  source = "git::https://github.com/datapointchris/terraform-aws-lakeworks-naming.git?ref=v0.2.0"

  for_each = merge(
    {
      pipeline = {
        domain   = local.spec.domain
        layer    = "silver"
        pipeline = replace(local.spec.name, "${local.spec.domain}-", "")
      }
    },
    { for db, naming in local.database_naming : db => merge(naming, { pipeline = "" }) },
  )

  env        = var.env
  domain     = each.value.domain
  pipeline   = each.value.pipeline
  layer      = each.value.layer
  owner      = local.spec.owner
  account_id = local.account
}

# ---------------------------------------------------------------- identity

resource "aws_iam_role" "task" {
  name = module.naming["pipeline"].task_role

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# The Glue catalog and S3 data statements are generated from the spec's `reads` and `writes`.
# README.md's section on pipeline.yml says what that guarantees.
data "aws_iam_policy_document" "task" {
  # Glue fetches the script and the staged files with this role, from this commit's artifact only.
  statement {
    sid       = "ReadJobArtifact"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["arn:aws:s3:::${local.artifact_prefix}/*"]
  }

  # A write table is read too: an Iceberg overwrite reads the current metadata and manifests, and
  # the audit reads the staged branch back.
  statement {
    sid       = "ReadDeclaredTableData"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = [for t in setunion(local.reads, local.writes) : "${local.lake_bucket_arn}/${local.table_prefix[t]}/*"]
  }

  statement {
    sid       = "WriteDeclaredTableData"
    effect    = "Allow"
    actions   = ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = [for t in local.writes : "${local.lake_bucket_arn}/${local.table_prefix[t]}/*"]
  }

  # Iceberg's S3FileIO checks that a new file is absent before writing it. S3 answers that check
  # with 404 rather than 403 only to a caller that may list the key.
  statement {
    sid       = "ListDeclaredTableData"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [local.lake_bucket_arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = flatten([
        for t in setunion(local.reads, local.writes) : [local.table_prefix[t], "${local.table_prefix[t]}/*"]
      ])
    }
  }

  statement {
    sid    = "ReadDeclaredTables"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartitions",
    ]
    resources = concat(
      ["arn:aws:glue:${var.region}:${local.account}:catalog"],
      [for db in local.read_databases : "arn:aws:glue:${var.region}:${local.account}:database/${db}"],
      [for t in local.reads : "arn:aws:glue:${var.region}:${local.account}:table/${replace(t, ".", "/")}"],
    )
  }

  # Write needs UpdateTable because an Iceberg commit repoints the table's metadata location, and
  # branch creation for write-audit-publish is the same operation.
  statement {
    sid    = "WriteDeclaredTables"
    effect = "Allow"
    actions = [
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:GetTable",
      "glue:GetDatabase",
    ]
    resources = concat(
      ["arn:aws:glue:${var.region}:${local.account}:catalog"],
      [for db in local.write_databases : "arn:aws:glue:${var.region}:${local.account}:database/${db}"],
      [for t in local.writes : "arn:aws:glue:${var.region}:${local.account}:table/${replace(t, ".", "/")}"],
    )
  }

  statement {
    sid       = "Logs"
    effect    = "Allow"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents", "logs:CreateLogGroup"]
    resources = ["arn:aws:logs:${var.region}:${local.account}:log-group:${module.naming["pipeline"].log_group}*"]
  }

  # A spec database that the naming module does not build back, such as one spelled with a literal
  # env, would otherwise be granted under a name no platform database carries.
  lifecycle {
    precondition {
      condition = alltrue([for db in keys(local.database_naming) : module.naming[db].glue_database == db])
      error_message = "pipeline.yml names a database the naming module does not build for env ${var.env}: ${join(", ", [
        for db in keys(local.database_naming) : "${db} (naming builds ${coalesce(module.naming[db].glue_database, "nothing")})"
        if module.naming[db].glue_database != db
      ])}."
    }
  }
}

resource "aws_iam_role_policy" "task" {
  name   = "declared-access"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.task.json
}

# ---------------------------------------------------------------- compute

resource "aws_cloudwatch_log_group" "job" {
  name = module.naming["pipeline"].log_group

  # Never left unset. CloudWatch bills on ingested volume, and a chatty Spark job at DEBUG can cost
  # more in logs than in compute.
  retention_in_days = var.env == "prod" ? 30 : 14
}

resource "aws_glue_job" "conform" {
  name              = module.naming["pipeline"].glue_job
  role_arn          = aws_iam_role.task.arn
  glue_version      = local.job.glue_version
  worker_type       = local.job.worker_type
  number_of_workers = local.workers
  timeout           = local.job.timeout_minutes

  # One run at a time. A schedule that fires while the previous run is still going would otherwise
  # stack executions and write the same rows twice.
  execution_property {
    max_concurrent_runs = local.job.max_concurrent_runs
  }

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${local.artifact_prefix}/${local.job.entrypoint}"
  }

  # The spec's arguments merge first, so the warehouse, the environment and the staged files, which
  # this module derives from the naming module, var.env and the artifact sha, cannot be redirected
  # from the spec. The job fills its tables' {env} from LAKEWORKS_ENV, as the grants below do.
  default_arguments = merge(local.spec_arguments, {
    "--enable-glue-datacatalog"          = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--LAKEWORKS_WAREHOUSE"              = "s3://${module.naming["pipeline"].lake_bucket}/${module.naming["pipeline"].warehouse_prefix}/"
    "--LAKEWORKS_ENV"                    = var.env
    "--extra-files"                      = "s3://${local.artifact_prefix}/sources/,s3://${local.artifact_prefix}/pipeline.yml"
  })

  lifecycle {
    precondition {
      condition     = local.job.type == "glue_spark"
      error_message = "This root module provisions a Glue Spark job; pipeline.yml declares ${local.job.type}."
    }
  }
}
