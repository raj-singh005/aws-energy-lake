import unittest
import json
from unittest.mock import patch
from moto import mock_aws
import boto3
from lake import ROOT
from test_lake import DAY
from cloud import publish, query, DB, TABLE

class Cloud(unittest.TestCase):
    @mock_aws
    def test_catalog(self):
        bucket="gb-grid-demo-test"
        s3=boto3.client("s3",region_name="us-east-1")
        s3.create_bucket(Bucket=bucket)
        for _ in range(2):
            publish(bucket,DAY,json.loads((ROOT/"sample.json").read_text()))
        self.assertEqual(s3.list_objects_v2(Bucket=bucket)["KeyCount"],2)
        glue=boto3.client("glue")
        parts=glue.get_partitions(DatabaseName=DB,TableName=TABLE)["Partitions"]
        self.assertEqual([p["Values"] for p in parts],[[str(DAY)]])
        self.assertEqual(parts[0]["StorageDescriptor"]["Location"],f"s3://{bucket}/gb-carbon/curated/day={DAY}/")

    @patch("cloud.boto3.client")
    def test_athena(self,client):
        api=client.return_value
        api.start_query_execution.return_value={"QueryExecutionId":"demo"}
        api.get_query_execution.return_value={"QueryExecution":{"Status":{"State":"SUCCEEDED"}}}
        api.get_query_results.return_value={"ResultSet":{"Rows":[{"Data":[{"VarCharValue":"48"}]}]}}
        self.assertEqual(query("demo",DAY,DAY),[["48"]])
        self.assertIn(str(DAY),api.start_query_execution.call_args.kwargs["QueryString"])
        api.get_query_execution.return_value={"QueryExecution":{"Status":{"State":"FAILED"}}}
        with self.assertRaises(RuntimeError):
            query("demo",DAY,DAY)
