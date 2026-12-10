import logging
import sys
import click
from concurrent.futures import ThreadPoolExecutor

from digital_land.collection import Collection

from collection_task.downloading import download_file
from collection_task.filtering import (
    apply_offset_and_limit,
    build_dataset_resource_pairs,
    load_state_resources,
)

logger = logging.getLogger(__name__)


def download_dataset_resource(
    collection_dir,
    bucket=None,
    base_url=None,
    collection_name=None,
    dataset_resource_dir="var/dataset-resource/",
    dataset=None,
    max_threads=4,
    state_path=None,
    offset=None,
    limit=None,
):
    """Download dataset resource log files for all resources in the collection.

    These small CSVs record the code version, config hash, and specification hash
    used when each resource was last processed. They are used to determine whether
    a resource needs reprocessing on subsequent runs.

    404s for resources that have never been processed are expected and ignored.

    A transform batch passes state_path, offset and limit to download only the logs
    for its own slice of state.json.

    Args:
        collection_dir: Path to the collection directory
        bucket: S3 bucket name (optional if base_url provided)
        base_url: Base HTTP(S) URL (optional if bucket provided)
        collection_name: Collection name used in URL construction
        dataset_resource_dir: Local directory to store dataset resource logs
        dataset: Optional dataset name to filter downloads
        max_threads: Maximum concurrent download threads
        state_path: Optional path to state.json for the ordered resource list; requires dataset
        offset: Optional offset into the ordered resource list
        limit: Optional number of resources from the ordered resource list

    Returns:
        Tuple of (downloaded_count, not_found_count)
    """
    if not bucket and not base_url:
        raise ValueError("Either bucket or base_url must be provided")

    if state_path:
        if not dataset:
            raise ValueError("dataset is required when state_path is provided")
        pairs = load_state_resources(state_path, dataset=dataset)
    else:
        collection = Collection(name=None, directory=collection_dir)
        collection.load()
        pairs = build_dataset_resource_pairs(
            collection.dataset_resource_map(), dataset=dataset
        )
    pairs = apply_offset_and_limit(pairs, offset=offset, limit=limit, dataset=dataset)

    logger.info(f"Downloading dataset resource logs for {len(pairs)} resources...")

    # Build URL -> local path map
    url_map = {}
    for ds, resource in pairs:
        local_path = f"{dataset_resource_dir}{ds}/{resource}.csv"
        remote_path = f"{dataset_resource_dir}{ds}/{resource}.csv"

        if bucket:
            url = f"s3://{bucket}/{collection_name}-collection/{remote_path}"
        else:
            base = base_url.rstrip("/") + "/"
            url = f"{base}{collection_name}-collection/{remote_path}"

        url_map[url] = local_path

    # Download concurrently using download_file directly (not download_files) so
    # that 404s for new/unprocessed resources don't raise an error.
    downloaded = 0
    with ThreadPoolExecutor(max_threads) as executor:
        futures = {
            executor.submit(
                download_file, url, path, raise_error=False, max_retries=1
            ): url
            for url, path in url_map.items()
        }
        for future in futures:
            if future.result():
                downloaded += 1

    not_found = len(pairs) - downloaded
    logger.info(
        f"Downloaded {downloaded} dataset resource logs "
        f"({not_found} not found - these resources will be processed)"
    )

    return downloaded, not_found


@click.command()
@click.option(
    "--collection-dir",
    required=True,
    type=click.Path(exists=True),
    help="Path to the collection directory",
)
@click.option(
    "--bucket",
    default=None,
    help="S3 bucket name to download from",
)
@click.option(
    "--base-url",
    default=None,
    help="Base URL for HTTP(S) downloads (e.g., https://files.planning.data.gov.uk/)",
)
@click.option(
    "--collection-name",
    required=True,
    help="Collection name (e.g., 'brownfield-land')",
)
@click.option(
    "--dataset-resource-dir",
    default="var/dataset-resource/",
    help="Local directory to store dataset resource logs",
)
@click.option(
    "--dataset",
    default=None,
    help="Filter downloads to only this dataset",
)
@click.option(
    "--max-threads",
    default=4,
    type=int,
    help="Maximum number of concurrent download threads",
)
@click.option(
    "--state-path",
    default=None,
    type=click.Path(exists=True),
    help="Path to state.json for the ordered resource list (requires --dataset)",
)
@click.option("--offset", default=None, type=int, help="Offset for filtering resources")
@click.option("--limit", default=None, type=int, help="Limit for filtering resources")
@click.option(
    "--quiet",
    is_flag=True,
    help="Suppress progress output (only show warnings and errors)",
)
@click.option(
    "--debug",
    is_flag=True,
    help="Enable debug logging",
)
def run_command(
    collection_dir,
    bucket,
    base_url,
    collection_name,
    dataset_resource_dir,
    dataset,
    max_threads,
    state_path,
    offset,
    limit,
    quiet,
    debug,
):
    """Download dataset resource logs from S3 or HTTP(S).

    Run this before calculating state (for accurate transform counts) and before
    transforming (to skip already up-to-date resources).

    Either --bucket or --base-url must be provided.
    """
    if debug:
        logging.basicConfig(level=logging.DEBUG, format="%(levelname)s: %(message)s")
    elif quiet:
        logging.basicConfig(level=logging.WARNING, format="%(levelname)s: %(message)s")
    else:
        logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    if not bucket and not base_url:
        click.echo("Error: Either --bucket or --base-url must be provided", err=True)
        sys.exit(1)

    try:
        downloaded, not_found = download_dataset_resource(
            collection_dir=collection_dir,
            bucket=bucket,
            base_url=base_url,
            collection_name=collection_name,
            dataset_resource_dir=dataset_resource_dir,
            dataset=dataset,
            max_threads=max_threads,
            state_path=state_path,
            offset=offset,
            limit=limit,
        )
        click.echo(
            f"Done: {downloaded} logs downloaded, {not_found} not found (will be processed)"
        )
    except ValueError as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)
    except Exception as e:
        click.echo(f"Unexpected error: {e}", err=True)
        sys.exit(1)


if __name__ == "__main__":
    run_command()
