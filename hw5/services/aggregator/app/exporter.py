import json
import logging
from datetime import date, datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

log = logging.getLogger("aggregator.export")


class NoDataError(RuntimeError):
    pass


class S3Exporter:
    def __init__(self, settings, pg):
        self.settings = settings
        self.pg = pg
        self.s3 = boto3.client("s3", endpoint_url=settings.s3_endpoint, aws_access_key_id=settings.s3_access_key,
                               aws_secret_access_key=settings.s3_secret_key, region_name="us-east-1")

    def export(self, d: date) -> dict:
        metrics = self.pg.fetch_metrics(d)
        if not metrics:
            raise NoDataError(f"no aggregates for {d}")
        body = json.dumps({
            "date": d.isoformat(),
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "summary": {m["metric_name"]: m["value"] for m in metrics if m["dimension"] == ""},
            "metrics": metrics,
        }, indent=2).encode()
        key = f"daily/{d.isoformat()}/aggregates.json"
        try:
            self.s3.create_bucket(Bucket=self.settings.s3_bucket)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise
        self.s3.put_object(Bucket=self.settings.s3_bucket, Key=key, Body=body)
        log.info("exported %d metrics for %s to s3://%s/%s", len(metrics), d, self.settings.s3_bucket, key)
        return {"date": d.isoformat(), "uri": f"s3://{self.settings.s3_bucket}/{key}", "metrics": len(metrics)}

    def export_recent(self) -> None:
        today = datetime.now(timezone.utc).date()
        for k in range(self.settings.export_days, 0, -1):
            try:
                self.export(today - timedelta(days=k))
            except NoDataError:
                pass
            except Exception as exc:
                log.error("export of %s failed, will retry next run: %s", today - timedelta(days=k), exc)
