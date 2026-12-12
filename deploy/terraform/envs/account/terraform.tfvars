# Stage 7 step 8b: the account root. Personal values go to *.auto.tfvars (gitignored):
#   owner.auto.tfvars   owner = "<your handle>"
#   alerts.auto.tfvars  alert_emails = ["<you>@<domain>"]
#                       github_repository = "<owner>/<repo>"     # for the CI / cloud-env roles
region               = "ap-south-1"
alert_thresholds_usd = [10, 25, 50] # PRD cost controls
cap_usd              = 60           # hard cap: deny new instances + stop every tagged instance
