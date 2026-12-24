"""Single-writer S3 partitions and an external table in a dedicated Glue database."""
import json
import time
from datetime import date
from pathlib import Path
import boto3
from lake import partition, SCHEMA

DB, TABLE = "gb_carbon_demo", "grid_readings"


def publish(bucket, day, payload):
    if type(day) is not date:
        raise ValueError("Expected a date")
    s3, glue = boto3.client("s3"), boto3.client("glue")
    prefix = f"gb-carbon/curated/day={day}/"
    key = prefix+"readings.parquet"
    s3.put_object(Bucket=bucket,Key=f"gb-carbon/raw/{day}.json",Body=json.dumps(payload).encode())
    try:
        previous = s3.get_object(Bucket=bucket,Key=key)["Body"].read()
    except s3.exceptions.NoSuchKey:
        previous = None
    data = partition(day,payload,previous)
    base = f"s3://{bucket}/gb-carbon/curated/"
    storage = {
        "Columns":[{"Name":col.name,"Type":"string" if col.name=="start_utc" else "int"} for col in SCHEMA],
        "Location":base,
        "InputFormat":"org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
        "OutputFormat":"org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
        "SerdeInfo":{"SerializationLibrary":"org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"}
    }
    try:
        glue.create_database(DatabaseInput={"Name":DB})
    except glue.exceptions.AlreadyExistsException:
        pass
    keys = [{"Name":"day","Type":"string"}]
    try:
        glue.create_table(DatabaseName=DB,TableInput={"Name":TABLE,"TableType":"EXTERNAL_TABLE",
                          "StorageDescriptor":storage,"PartitionKeys":keys,"Parameters":{"classification":"parquet"}})
    except glue.exceptions.AlreadyExistsException:
        table = glue.get_table(DatabaseName=DB,Name=TABLE)["Table"]
        actual = table["StorageDescriptor"]
        if (actual["Location"]!=base or actual["Columns"]!=storage["Columns"] or table["PartitionKeys"]!=keys):
            raise ValueError("Existing table targets a different lake or schema")
    s3.put_object(Bucket=bucket,Key=key,Body=data)
    storage["Location"]=base+f"day={day}/"
    try:
        glue.create_partition(DatabaseName=DB,TableName=TABLE,
                              PartitionInput={"Values":[str(day)],"StorageDescriptor":storage})
    except glue.exceptions.AlreadyExistsException:
        part = glue.get_partition(DatabaseName=DB,TableName=TABLE,PartitionValues=[str(day)])["Partition"]
        if part["StorageDescriptor"]["Location"]!=storage["Location"]:
            raise ValueError("Partition points elsewhere")
    return key


def query(bucket, first, last):
    if type(first) is not date or type(last) is not date or last < first:
        raise ValueError("Invalid dates")
    sql = Path(__file__).with_name("report.sql").read_text().format(first=first,last=last)
    athena = boto3.client("athena")
    job = athena.start_query_execution(QueryString=sql,QueryExecutionContext={"Database":DB},
        ResultConfiguration={"OutputLocation":f"s3://{bucket}/gb-carbon/results/"})["QueryExecutionId"]
    for _ in range(60):
        status = athena.get_query_execution(QueryExecutionId=job)["QueryExecution"]["Status"]
        if status["State"]=="SUCCEEDED":
            rows = athena.get_query_results(QueryExecutionId=job)["ResultSet"]["Rows"]
            return [[v.get("VarCharValue") for v in row["Data"]] for row in rows]
        if status["State"] in ("FAILED","CANCELLED"):
            raise RuntimeError(status)
        time.sleep(2)
    athena.stop_query_execution(QueryExecutionId=job)
    raise TimeoutError(job)
