import json

import pytest

import download_dataset_resource
from download_dataset_resource import download_dataset_resource as download


@pytest.fixture
def downloaded_urls(mocker):
    urls = []

    def fake_download_file(url, path, raise_error=False, max_retries=1):
        urls.append(url)
        return True

    mocker.patch.object(download_dataset_resource, "download_file", fake_download_file)
    return urls


@pytest.fixture
def state_path(tmp_path):
    path = tmp_path / "state.json"
    path.write_text(
        json.dumps(
            {
                "transform_resources": {
                    "tree": ["r0", "r1", "r2", "r3", "r4"],
                    "tree-zone": ["z0"],
                }
            }
        )
    )
    return str(path)


def resources(urls):
    return [url.rsplit("/", 1)[-1].removesuffix(".csv") for url in urls]


def test_downloads_only_the_batch_slice_of_state(tmp_path, state_path, downloaded_urls):
    downloaded, not_found = download(
        collection_dir=str(tmp_path),
        bucket="bucket",
        collection_name="tree-preservation-order",
        dataset="tree",
        state_path=state_path,
        offset=2,
        limit=2,
    )

    assert sorted(resources(downloaded_urls)) == ["r2", "r3"]
    assert downloaded_urls[0].startswith(
        "s3://bucket/tree-preservation-order-collection/var/dataset-resource/tree/"
    )
    assert (downloaded, not_found) == (2, 0)


def test_downloads_all_of_the_dataset_in_state_without_offset_or_limit(
    tmp_path, state_path, downloaded_urls
):
    download(
        collection_dir=str(tmp_path),
        bucket="bucket",
        collection_name="tree-preservation-order",
        dataset="tree",
        state_path=state_path,
    )

    assert sorted(resources(downloaded_urls)) == ["r0", "r1", "r2", "r3", "r4"]


def test_state_path_requires_dataset(tmp_path, state_path, downloaded_urls):
    with pytest.raises(ValueError):
        download(
            collection_dir=str(tmp_path),
            bucket="bucket",
            collection_name="tree-preservation-order",
            state_path=state_path,
        )


def test_without_state_path_uses_the_collection(tmp_path, mocker, downloaded_urls):
    collection = mocker.patch.object(download_dataset_resource, "Collection")
    collection.return_value.dataset_resource_map.return_value = {
        "tree": {"r1", "r0"},
        "tree-zone": {"z0"},
    }

    download(
        collection_dir=str(tmp_path),
        bucket="bucket",
        collection_name="tree-preservation-order",
        dataset="tree",
    )

    assert sorted(resources(downloaded_urls)) == ["r0", "r1"]
