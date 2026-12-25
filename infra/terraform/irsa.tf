variable "cluster_name" {
  type        = string
  description = "Existing EKS cluster with IAM OIDC enabled"
}

data "aws_eks_cluster" "lake" {
  name = var.cluster_name
}

data "aws_iam_openid_connect_provider" "lake" {
  url = data.aws_eks_cluster.lake.identity[0].oidc[0].issuer
}

data "aws_region" "lake" {}
data "aws_caller_identity" "lake" {}

locals {
  issuer = trimprefix(data.aws_eks_cluster.lake.identity[0].oidc[0].issuer, "https://")
  glue   = "arn:aws:glue:${data.aws_region.lake.region}:${data.aws_caller_identity.lake.account_id}"
  bucket = aws_s3_bucket.lake.arn
  tables = ["bronze", "silver", "gold"]
  workloads = {
    stream      = { read = ["bronze", "silver"], write = ["bronze", "silver"] }
    gold        = { read = ["silver", "gold"], write = ["gold"] }
    maintenance = { read = local.tables, write = local.tables }
    airflow     = { read = ["silver", "gold"], write = [] }
    trino       = { read = local.tables, write = [] }
  }
  # Executors inherit data access but have no Kubernetes pod creation rights.
  accounts = { for name, w in local.workloads : name => (
    length(w.write) == 0 ? [name] : [name, "${name}-executor"]
  ) }
  prefixes = { for name, w in local.workloads : name => concat(
    [for t in w.read : "warehouse/payments.db/${t}/${name == "airflow" ? "metadata/" : ""}*"],
    name == "stream" ? ["checkpoints/payments/*"] : []
  ) }
}

resource "aws_iam_role" "payments" {
  for_each    = local.accounts
  name_prefix = "payments-${each.key}-"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = data.aws_iam_openid_connect_provider.lake.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "${local.issuer}:aud" = "sts.amazonaws.com"
          "${local.issuer}:sub" = [for sa in each.value : "system:serviceaccount:payments:${sa}"]
        }
      }
    }]
  })
}

resource "aws_iam_role_policy" "payments" {
  for_each = local.workloads
  role     = aws_iam_role.payments[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Effect = "Allow"
        Action = each.key == "airflow" ? ["glue:GetTable"] : [
          "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"
        ]
        Resource = concat(["${local.glue}:catalog", aws_glue_catalog_database.payments.arn],
        [for t in each.value.read : "${local.glue}:table/payments/${t}"])
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = [for p in local.prefixes[each.key] : "${local.bucket}/${p}"]
      }
      ], [for rule in [
        {
          Effect   = "Allow"
          Action   = "s3:GetBucketLocation"
          Resource = local.bucket
        },
        {
          Effect    = "Allow"
          Action    = "s3:ListBucket"
          Resource  = local.bucket
          Condition = { StringLike = { "s3:prefix" = local.prefixes[each.key] } }
        }
        ] : rule if each.key != "airflow"], [for rule in [
        {
          Effect = "Allow"
          Action = each.key == "maintenance" ? ["glue:UpdateTable"] : ["glue:CreateTable", "glue:UpdateTable"]
          Resource = concat(["${local.glue}:catalog", aws_glue_catalog_database.payments.arn],
          [for t in each.value.write : "${local.glue}:table/payments/${t}"])
        },
        {
          Effect = "Allow"
          Action = ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
          Resource = concat(
            [for t in each.value.write : "${local.bucket}/warehouse/payments.db/${t}/*"],
            each.key == "stream" ? ["${local.bucket}/checkpoints/payments/*"] : []
          )
        }
    ] : rule if length(each.value.write) > 0])
  })
}

output "accounts" {
  description = "Render with terraform output -raw accounts after provisioning IAM"
  value = jsonencode({
    apiVersion = "v1", kind = "List"
    items = flatten([for name, accounts in local.accounts : [for sa in accounts : {
      apiVersion = "v1", kind = "ServiceAccount"
      metadata = {
        namespace   = "payments"
        name        = sa
        annotations = { "eks.amazonaws.com/role-arn" = aws_iam_role.payments[name].arn }
      }
    }]])
  })
}
