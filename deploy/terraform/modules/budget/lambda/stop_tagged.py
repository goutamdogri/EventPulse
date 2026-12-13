"""Stage 7 step 8b (S7-F3): the hard cap's last resort.

Subscribed to the cap SNS topic of modules/budget: when the monthly EventPulse spend crosses the cap, it
  1. sets every Auto Scaling group tagged <TAG_KEY>=<TAG_VALUE> to min = desired = 0 (otherwise the groups would
     replace the instances it stops), and
  2. stops every running or pending EC2 instance with that tag.
Nothing else: it never terminates, never touches untagged resources, never deletes data (EBS volumes stay; the
operator decides). DRY_RUN=true only logs. The IAM policy only allows stop / update on resources with the tag.
"""
import json
import os


def _tag_filter(key, value):
    return [{"Name": f"tag:{key}", "Values": [value]}]


def stop_tagged(ec2, autoscaling, key, value, dry_run=False):
    """Returns what was (or, in dry run, would be) stopped: {"asgs": [...], "instances": [...]}."""
    asgs = []
    for page in autoscaling.get_paginator("describe_auto_scaling_groups").paginate(
        Filters=[{"Name": f"tag:{key}", "Values": [value]}]
    ):
        for g in page["AutoScalingGroups"]:
            if any(t["Key"] == key and t["Value"] == value for t in g.get("Tags", [])):
                asgs.append(g["AutoScalingGroupName"])
    instances = []
    for page in ec2.get_paginator("describe_instances").paginate(
        Filters=_tag_filter(key, value) + [{"Name": "instance-state-name", "Values": ["pending", "running"]}]
    ):
        for r in page["Reservations"]:
            for i in r["Instances"]:
                if any(t["Key"] == key and t["Value"] == value for t in i.get("Tags", [])):
                    instances.append(i["InstanceId"])
    if not dry_run:
        for name in asgs:
            autoscaling.update_auto_scaling_group(AutoScalingGroupName=name, MinSize=0, DesiredCapacity=0)
        # stop in batches (the API takes a list; 50 keeps each call small)
        for n in range(0, len(instances), 50):
            ec2.stop_instances(InstanceIds=instances[n : n + 50])
    return {"asgs": asgs, "instances": instances, "dry_run": dry_run}


def handler(event, context):  # pragma: no cover - the AWS entry point; stop_tagged is what the tests exercise
    import boto3  # in the Lambda runtime

    key = os.environ.get("TAG_KEY", "project")
    value = os.environ.get("TAG_VALUE", "eventpulse")
    dry_run = os.environ.get("DRY_RUN", "false").lower() == "true"
    result = stop_tagged(boto3.client("ec2"), boto3.client("autoscaling"), key, value, dry_run)
    print(json.dumps({"event": "eventpulse-budget-cap", "tag": f"{key}={value}", **result}))
    return result
