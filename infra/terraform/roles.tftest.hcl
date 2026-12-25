mock_provider "aws" {
  mock_data "aws_eks_cluster" {
    defaults = { identity = [{ oidc = [{ issuer = "https://issuer.example" }] }] }
  }
  mock_resource "aws_s3_bucket" {
    defaults = { arn = "arn:aws:s3:::test" }
  }
}
run "check_roles" {
  command = apply
  variables {
    cluster_name = "sample"
    bucket_name  = "payments-eks-sandbox-sample"
  }
  assert {
    condition     = length(jsondecode(output.accounts).items) == 8
    error_message = "Missing workload identity"
  }
  assert {
    condition     = alltrue([for name, role in aws_iam_role_policy.payments : strcontains(role.policy, "checkpoints/") == (name == "stream")])
    error_message = "Only stream can access checkpoints"
  }
}
