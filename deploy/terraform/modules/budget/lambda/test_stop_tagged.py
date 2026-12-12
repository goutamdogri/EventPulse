"""Unit tests of the cap Lambda (python3 -m unittest, no AWS, no boto3)."""
import unittest

from stop_tagged import stop_tagged

TAG = [{"Key": "project", "Value": "eventpulse"}]


class FakePaginator:
    def __init__(self, pages):
        self.pages = pages
        self.kwargs = None

    def paginate(self, **kwargs):
        self.kwargs = kwargs
        return self.pages


class FakeEC2:
    def __init__(self, instances):
        self.pager = FakePaginator([{"Reservations": [{"Instances": instances}]}])
        self.stopped = []

    def get_paginator(self, name):
        assert name == "describe_instances"
        return self.pager

    def stop_instances(self, InstanceIds):
        self.stopped.extend(InstanceIds)


class FakeASG:
    def __init__(self, groups):
        self.pager = FakePaginator([{"AutoScalingGroups": groups}])
        self.updated = []

    def get_paginator(self, name):
        assert name == "describe_auto_scaling_groups"
        return self.pager

    def update_auto_scaling_group(self, **kwargs):
        self.updated.append(kwargs)


class StopTaggedTest(unittest.TestCase):
    def setUp(self):
        self.ec2 = FakeEC2([
            {"InstanceId": "i-ours", "Tags": TAG},
            # the filter is the API's job, but a wrong answer must still never stop an untagged instance
            {"InstanceId": "i-someone-elses", "Tags": [{"Key": "project", "Value": "other"}]},
            {"InstanceId": "i-untagged"},
        ])
        self.asg = FakeASG([
            {"AutoScalingGroupName": "eventpulse-cloud-test-spot", "Tags": TAG},
            {"AutoScalingGroupName": "other-group", "Tags": []},
        ])

    def test_stops_only_tagged_instances_and_zeroes_tagged_groups(self):
        r = stop_tagged(self.ec2, self.asg, "project", "eventpulse")
        self.assertEqual(self.ec2.stopped, ["i-ours"])
        self.assertEqual(self.asg.updated, [{"AutoScalingGroupName": "eventpulse-cloud-test-spot", "MinSize": 0, "DesiredCapacity": 0}])
        self.assertEqual(r["instances"], ["i-ours"])

    def test_asks_only_for_running_tagged_instances(self):
        stop_tagged(self.ec2, self.asg, "project", "eventpulse")
        filters = {f["Name"]: f["Values"] for f in self.ec2.pager.kwargs["Filters"]}
        self.assertEqual(filters["tag:project"], ["eventpulse"])
        self.assertEqual(sorted(filters["instance-state-name"]), ["pending", "running"])

    def test_dry_run_changes_nothing(self):
        r = stop_tagged(self.ec2, self.asg, "project", "eventpulse", dry_run=True)
        self.assertEqual(self.ec2.stopped, [])
        self.assertEqual(self.asg.updated, [])
        self.assertEqual(r["instances"], ["i-ours"])
        self.assertTrue(r["dry_run"])

    def test_batches_of_fifty(self):
        ec2 = FakeEC2([{"InstanceId": f"i-{n}", "Tags": TAG} for n in range(120)])
        calls = []
        ec2.stop_instances = lambda InstanceIds: calls.append(len(InstanceIds))
        stop_tagged(ec2, FakeASG([]), "project", "eventpulse")
        self.assertEqual(calls, [50, 50, 20])


if __name__ == "__main__":
    unittest.main()
