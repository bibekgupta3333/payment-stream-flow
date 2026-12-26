mock_provider "aws" {}
variables {
  cluster_name = "payments-test"
}

run "leave_shared_cluster_untouched" {
  command = plan
  assert {
    condition     = length(aws_eks_addon.managed) == 0
    error_message = "Shared add-ons must be opt-in."
  }
}

run "select_managed_addons" {
  command = plan
  variables {
    addons = {
      vpc-cni        = { service_account_role_arn = "arn:aws:iam::123456789012:role/test-cni" }
      coredns        = {}
      kube-proxy     = {}
      metrics-server = {}
    }
  }
  assert {
    condition = length(aws_eks_addon.managed) == 4 && alltrue([
      for addon in aws_eks_addon.managed : addon.preserve && addon.resolve_conflicts_on_create == "NONE" && addon.resolve_conflicts_on_update == "PRESERVE"
    ])
    error_message = "Keep existing cluster configuration intact."
  }
}

run "reject_controller_as_managed_addon" {
  command = plan
  variables {
    addons = { karpenter = {} }
  }
  expect_failures = [var.addons]
}
