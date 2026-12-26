# Separate root and state for add-ons shared by every workload on the cluster.
terraform {
  required_version = ">= 1.7"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

variable "cluster_name" {
  type = string
}

variable "addons" {
  description = "Only explicitly selected EKS add-ons are managed. Pin compatible builds after review."
  type = map(object({
    version                  = optional(string)
    service_account_role_arn = optional(string)
    configuration_values     = optional(string)
  }))
  default = {}
  validation {
    condition = alltrue([
      for name in keys(var.addons) : contains(["vpc-cni", "coredns", "kube-proxy", "metrics-server"], name)
    ])
    error_message = "Choose vpc-cni, coredns, kube-proxy or metrics-server."
  }
}

resource "aws_eks_addon" "managed" {
  for_each = var.addons

  cluster_name             = var.cluster_name
  addon_name               = each.key
  addon_version            = each.value.version
  service_account_role_arn = each.value.service_account_role_arn
  configuration_values     = each.value.configuration_values

  resolve_conflicts_on_create = "NONE"
  resolve_conflicts_on_update = "PRESERVE"
  preserve                    = true
  lifecycle {
    prevent_destroy = true
  }
}

output "versions" {
  value = { for name, addon in aws_eks_addon.managed : name => addon.addon_version }
}
