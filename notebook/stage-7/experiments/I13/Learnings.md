# I13 Learnings: drift and interrupted applies

Infrastructure as code works only while the code is the truth. Two everyday things break that:

- **Someone changes something by hand**, in the console or with the CLI, to fix an incident or try something.
- **An apply stops halfway**: a laptop closes, a CI job is cancelled, a network drops.

The first makes the real infrastructure differ from the code (drift). The second leaves the state file, the lock and the real resources out of step with each other. I13 does both on purpose on the cloud-test environment, and looks at what `terraform plan` sees and what it takes to get back to clean.

See also: [deploy/terraform/envs/cloud-test/README.md](../../../../deploy/terraform/envs/cloud-test/README.md) and [Explanation.md](Explanation.md) for the purpose and predictions.

## Concepts

**State, config and reality.** Terraform keeps a state file: what it created, with IDs and attributes. On `plan` it refreshes the state from the real resources, compares that with the config, and proposes changes.
- **Drift:** the real resource changed since the last apply. The plan reports it as `resource_drift`.
- **The plan's changes:** what it would do to bring reality back to the config.

**Terraform only sees what it manages.** A resource in the state is refreshed and compared. Anything else isn't. In cloud-test, the k3s server is an `aws_instance` in the state, so a tag added to it shows as drift. The other nodes are made by an autoscaling group from a launch template: Terraform manages the group and the template, not the instances. A tag added to one of those nodes is invisible to Terraform. The group's instances are the group's business (and `ignore_changes = [desired_capacity]` says the same for their count).

**Tags are managed as a whole.** For a managed resource, `tags` in the config is the full set. An extra tag added by hand is drift, and the plan wants to remove it (an in-place update). With `default_tags` on the provider, `tags_all` is compared too.

**The state lock.** An apply or plan takes a lock so two runs can't change the state at once. Here it's an S3 lock file next to the state (`use_lockfile = true`). A process killed with SIGKILL can't release it, so the lock stays. Every later plan or apply fails with "Error acquiring the state lock" and the lock's ID, until someone runs `terraform force-unlock <ID>`. That's a deliberate human step: Terraform can't know the holder is dead.

**What `-replace` does, in which order.** `terraform apply -replace=<addr>` destroys and recreates one resource. Without `create_before_destroy` (the launch template here has none), the order is: refresh everything, destroy the old one, create the new one, then update whatever references it (the autoscaling group's template ID).

A kill can land anywhere in that:
- **During refresh:** nothing changed, but the lock is left.
- **After the destroy:** the group points at a template that no longer exists. Its running instances are fine, but it can't launch new ones.
- **After the create:** a new template exists that the state may not know about. That's an orphan, which is a leak and also drift.

**Partial state.** Terraform writes the state as it goes. After a kill, the state can record that the old resource was destroyed and lack the new one. The next plan then wants to create it again. A resource created right before the kill can be missing from the state completely; a plan won't show it, and it's only found by looking in AWS.

## Signals and what they mean

- **Plan exit code.** 0 clean, 2 changes (drift or unfinished work), 1 error (a lock or an API error).
- **`resource_drift` entries.** Terraform noticed a hand change on a resource it manages.
- **Changes planned (add/change/remove).** What an apply would do. After an interrupt, adds mean an unfinished replacement.
- **Lock error and lock ID.** A stale lock: a person must force-unlock.
- **Launch templates before and after.** A higher count after the repair is an orphan that Terraform doesn't know about.
- **Ready nodes and the SLI.** Whether any of this reached the running system. Normally it shouldn't: tags and templates don't touch running instances.

## Pitfalls

- **Plan is not free.** Every plan refreshes every resource (about 40 here). It takes tens of seconds, takes the lock briefly, and calls AWS APIs.
- **"Clean plan" doesn't mean "no drift anywhere".** It means no drift on managed attributes of managed resources. The drift-agent cell shows a change a plan will never report.
- **`ignore_changes` hides drift on purpose.** The server's `ami` and the group's `desired_capacity` can change without the plan saying so.
- **Force-unlock is only safe if the holder is really dead.** Here `run.sh` knows the killed process is gone. In a team, unlocking a live apply corrupts the state.
- **Timing of the kill matters.** Whether 5 s or 20 s lands in the refresh, the destroy or the create depends on how fast AWS answers. The plan time before each run shows how long the refresh alone takes.
- **Not covered here:** the forgotten destroy. That's the budget alarm and the expiry from `make cloud-up HOURS=...` (step 8b).
