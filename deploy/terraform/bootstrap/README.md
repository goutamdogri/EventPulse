# State bootstrap (Stage 7 step 8a.1)

One S3 bucket holds the Terraform state of every EventPulse environment:

- versioned, so an earlier state can be restored after a bad apply; old versions expire after 30 days;
- SSE-S3 encrypted; public access blocked; bucket-owner-enforced; a bucket policy that refuses non-TLS requests;
- `prevent_destroy`.

Locking is S3 native (`use_lockfile = true`, Terraform >= 1.10): there is no DynamoDB table.

Run it once per AWS account, with credentials of an administrator (`aws sts get-caller-identity` shows who):

```bash
cd deploy/terraform/bootstrap
echo 'owner = "<your handle>"' > owner.auto.tfvars        # gitignored
terraform init
terraform apply                                              # local state, first time only
terraform output -raw backend_hcl                            # -> the envs' backend.hcl
```

Then move this root's own state into the bucket it created, so nothing important lives only on the laptop:

```bash
cp backend.tf.example backend.tf                             # fill in the bucket and region
terraform init -migrate-state                                # answer yes; then delete terraform.tfstate*
```

Every environment then uses the bucket with its own key (`envs/<env>/terraform.tfstate`):

```bash
terraform -chdir=../bootstrap output -raw backend_hcl > ../envs/cloud-test/backend.hcl
cp ../envs/cloud-test/backend.hcl ../envs/demo/backend.hcl
```

Cost: a few kilobytes of state and its old versions, effectively nothing. Do not destroy this root while any
environment exists: their state is in it.
