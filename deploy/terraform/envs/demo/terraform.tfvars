# demo sizing (Stage 7 step 8a): one always-on node for the whole system at values-demo.yaml sizes (3 small Kafka
# brokers, Postgres without replica, one ClickHouse, Prometheus + Grafana + Tempo, the services). 8 GiB is the
# smallest that fits on paper; measure it on the first apply and go to t3a.xlarge if pods stay Pending.
# Not here: owner (owner.auto.tfvars), operator_cidrs, edge_cidrs.
region         = "ap-south-1"
instance_type  = "t3a.large"
root_volume_gb = 40
