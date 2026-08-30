import argparse
import logging
import os
import re
import sys
import time
from typing import List, NamedTuple, Optional

from google.api_core.exceptions import NotFound
from google.cloud import bigquery, storage

logger = logging.getLogger(__name__)

# how long to wait between checks on the running load jobs
POLL_INTERVAL_SECONDS = 5


class LoadFailure(NamedTuple):
    """A file we couldn't load into bigquery, and why."""

    file: str
    error: str


def setup_logging():
    """Configure python logging to emit to stdout."""

    logging.basicConfig(
        level=logging.INFO,
        # display isoformat time, log level, module, line number, message
        format="%(asctime)s - %(levelname)s - %(name)s:%(lineno)s - %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def list_files(bucket_name: str, prefix: str, delimeter=None):
    """
    list all files in a google cloud storage uri
    """

    # create a client
    client = storage.Client()

    # create a bucket object
    bucket = client.get_bucket(bucket_name)

    # list all blobs in the bucket
    blobs: List[storage.Blob] = bucket.list_blobs(prefix=prefix, delimiter=delimeter)

    # return a list of all the blob names
    return [f"gs://{bucket_name}/{blob.name}" for blob in blobs]


def load_prefix_to_dataset(
    bucket_name: str,
    bucket_prefix: str,
    dataset_name: str,
    overwrite_tables: bool,
    table_name_prefix: str = "",
    exclude_tables: Optional[List[str]] = None,
) -> List[LoadFailure]:
    """
    load all data in google cloud storage at bucket_name/prefix into a bigquery dataset.

    dataset_name is the name of the destination dataset
    table_name_prefix is prepended to the table name for each file in the bucket_name
    exclude_tables is a list of regular expressions; a file whose table name matches
    any of them is not loaded

    a file that can't be loaded doesn't stop the other files from loading; returns a
    LoadFailure for every file that failed
    """

    # create a client
    client = bigquery.Client()

    # create a dataset reference
    dataset_ref = client.dataset(dataset_name)

    # create a dataset if it doesn't exist
    try:
        dataset = client.get_dataset(dataset_ref)
        logger.info(f"got dataset {dataset}")
    except NotFound:
        dataset = bigquery.Dataset(dataset_ref)
        dataset = client.create_dataset(dataset)

    # list all tables in dataset in one request so the lookup is faster
    all_tables_in_dataset = [
        table.table_id for table in client.list_tables(dataset_ref)
    ]

    # list all files in the gs_uri
    files = list_files(bucket_name, bucket_prefix)

    failures: List[LoadFailure] = []

    # create a load job for each file
    jobs = []
    for file in files:
        logger.info(f"processing file {file}")
        # remove file extensions
        table_name = os.path.splitext(os.path.basename(file))[0]
        # table_name must contain only letters (a-z, A-Z), numbers (0-9), or underscores (_), and must start with a letter
        table_name = re.sub(r"[^a-zA-Z0-9_]", "_", table_name)
        logger.info(table_name)
        if not table_name or not table_name[0].isalpha():
            # a file we can't name a table after isn't worth failing the whole run over
            logger.error(f"skipping {file}: table_name must start with a letter")
            failures.append(LoadFailure(file, "table_name must start with a letter"))
            continue
        table_name = f"{table_name_prefix}{table_name}"

        excluded_by = next(
            (pattern for pattern in exclude_tables or [] if re.search(pattern, table_name)),
            None,
        )
        if excluded_by is not None:
            logger.info(f"skipping {table_name}: excluded by {excluded_by}")
            continue

        try:
            load_job = client.load_table_from_uri(
                file,
                dataset_ref.table(table_name),
                job_config=bigquery.LoadJobConfig(
                    source_format=bigquery.SourceFormat.PARQUET,
                    # let bigquery widen decimal columns it can't fit in NUMERIC (which
                    # tops out at scale 9) instead of failing the file; parquet defaults
                    # to NUMERIC alone
                    # https://cloud.google.com/bigquery/docs/loading-data-cloud-storage-parquet#decimal_logical_type
                    decimal_target_types=["NUMERIC", "BIGNUMERIC", "STRING"],
                    # if overwrite is on, we always replace the table, otherwise we throw an errror if the table is non-empty
                    # https://cloud.google.com/bigquery/docs/reference/rest/v2/Job#JobConfigurationLoad.FIELDS.write_disposition
                    write_disposition="WRITE_TRUNCATE"
                    if overwrite_tables
                    else "WRITE_EMPTY",
                ),
            )
        except Exception as e:
            logger.exception(f"Could not start a load job for {file}")
            failures.append(LoadFailure(file, str(e)))
            continue

        jobs.append(load_job)
        logger.info(f"Started load job for {file} into {dataset_name}.{table_name}")

    while jobs:
        still_running = []
        for load_job in jobs:
            if not load_job.done():
                still_running.append(load_job)
                continue

            # collect the result of the load job; a failed job raises here
            try:
                load_job.result()
            except Exception as e:
                logger.error(
                    f"Error loading files {load_job.source_uris} into {load_job.destination}"
                )
                logger.error(load_job.error_result or e)
                failures.append(LoadFailure(", ".join(load_job.source_uris), str(e)))
            else:
                logger.info(
                    f"Completed job {load_job.job_id} to load files {load_job.source_uris} into {load_job.destination}"
                )

        jobs = still_running
        if jobs:
            time.sleep(POLL_INTERVAL_SECONDS)

    return failures


def load_all_datasets(
    bucket_name: str,
    bucket_prefix: str,
    table_name_prefix: str,
    overwrite_tables: bool,
    exclude_tables: Optional[List[str]] = None,
) -> List[LoadFailure]:
    """Lists all prefixes in a bucket, and calls load_prefix_to_dataset for each one

    a prefix that can't be loaded doesn't stop the other prefixes from loading; returns
    a LoadFailure for every file that failed
    """
    # create a client
    client = storage.Client()

    # create a bucket object
    bucket = client.get_bucket(bucket_name)

    blobs = bucket.list_blobs(prefix=bucket_prefix, delimiter="/")
    # due to an oddity in google cloud storage, we need to iterate over all the blobs to find the prefixes
    # this seems like there should be a better way...
    # https://github.com/googleapis/python-storage/issues/294
    for _ in blobs:
        pass

    failures: List[LoadFailure] = []

    for prefix in blobs.prefixes:
        # remove trailing slashes
        prefix = prefix.rstrip("/")
        #  Dataset IDs must be alphanumeric (plus underscores) and must be at most 1024 characters long.
        dataset_name = re.sub(r"[^a-zA-Z0-9_]", "_", prefix)
        try:
            failures.extend(
                load_prefix_to_dataset(
                    bucket_name,
                    bucket_prefix=prefix,
                    dataset_name=dataset_name,
                    table_name_prefix=table_name_prefix,
                    overwrite_tables=overwrite_tables,
                    exclude_tables=exclude_tables,
                )
            )
        except Exception as e:
            # keep going so one broken dataset doesn't hold up the rest
            logger.exception(f"Could not load prefix {prefix} into {dataset_name}")
            failures.append(LoadFailure(f"gs://{bucket_name}/{prefix}", str(e)))

    return failures


def main():
    setup_logging()
    # argparse should accept bucket_name, bucket_prefix, dataset_name, table_name_prefix as arguments
    parser = argparse.ArgumentParser(
        description="Load data from google cloud storage into bigquery"
    )
    parser.add_argument(
        "--bucket_name",
        help="The name of the google cloud storage bucket",
        required=True,
    )
    parser.add_argument(
        "--bucket_prefix", help="The prefix of the files to load", default=""
    )
    parser.add_argument(
        "--table_name_prefix",
        help="The prefix to prepend to the table name for each file in the bucket",
        default="",
    )
    parser.add_argument(
        "--exclude-table",
        help="Don't load files whose table name matches this regular expression "
        "(searched anywhere in the name, so anchor it with ^ to match a prefix). "
        "May be given more than once.",
        action="append",
        dest="exclude_tables",
        default=[],
        metavar="REGEX",
    )
    parser.add_argument(
        "--overwrite-tables",
        help="Overwrite tables if they exist",
        action="store_true",
        default=True,
    )

    args = parser.parse_args()

    # fail fast on a bad pattern rather than part way through the run
    for pattern in args.exclude_tables:
        try:
            re.compile(pattern)
        except re.error as e:
            parser.error(f"--exclude-table {pattern!r} is not a valid regex: {e}")

    failures = load_all_datasets(
        bucket_name=args.bucket_name,
        bucket_prefix=args.bucket_prefix,
        table_name_prefix=args.table_name_prefix,
        overwrite_tables=args.overwrite_tables,
        exclude_tables=args.exclude_tables,
    )

    # everything loadable has been loaded by now; report what didn't and exit nonzero
    # so the caller knows the snapshot is incomplete
    if failures:
        logger.error(f"{len(failures)} file(s) could not be loaded:")
        for failure in failures:
            logger.error(f"  {failure.file}: {failure.error}")
        sys.exit(1)

    logger.info("all files loaded")


if __name__ == "__main__":
    main()
