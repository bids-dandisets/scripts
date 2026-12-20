"""
Write the specification of a capsule that converts a Dandiset to BIDS and validates the result.

The capsule is run by generic-stamped-capsule (https://github.com/CodyCBakerPhD/generic-stamped-capsule),
which mints the Dandiset from its S3 manifest without downloading anything, runs
capsule/convert_and_validate.sh in an image over it, streamed through datalad-fuse, and records
both as `[DATALAD RUNCMD]` commits. Install it with `pip install -r scripts/requirements-capsule.txt`.

    python scripts/make_capsule.py 000006 --image nwb2bids.sif --output operation
    generic-stamped-capsule execute operation/capsule.toml --capsule capsules/000006

The manifest and the dandiset.yaml are named by the S3 versions they have now, so the
specification keeps naming the same files after the draft changes.
"""

import argparse
import pathlib
import shutil
import sys
import urllib.parse
import urllib.request

import generic_stamped_capsule

BUCKET_URL = "https://dandiarchive.s3.amazonaws.com"
ARCHIVE_URL = "https://dandiarchive.org"
# The schema update_bids_validations.py validates against: BEP32, from its pull request's build.
DEFAULT_SCHEMA = "https://bids-specification--2307.org.readthedocs.build/en/2307/schema.json"
OPERATION = pathlib.Path(__file__).parent / "capsule" / "convert_and_validate.sh"
CONFIG = pathlib.Path(__file__).parent / "base_bids_validation_config.json"
TIMEOUT_SECONDS = 60


def versioned_url(url: str) -> str:
    """Name the S3 version an object has now, which stays downloadable after the object changes."""
    request = urllib.request.Request(url, method="HEAD")
    with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
        version = response.headers.get("x-amz-version-id")
    if not version or version == "null":
        return url
    return f"{url}?{urllib.parse.urlencode({'versionId': version})}"


def build_specification(*, dandiset_id: str, image: str, schema: str | None, version: str = "draft") -> dict:
    """Describe the capsule's source, image and operation, as generic-stamped-capsule reads them."""
    base = f"{BUCKET_URL}/dandisets/{dandiset_id}/{version}"
    return {
        "capsule": {
            "name": "nwb2bids",
            "description": f"nwb2bids conversion and BIDS validation of Dandiset {dandiset_id} ({version})",
        },
        "sources": [
            {
                "name": dandiset_id,
                "manifest": versioned_url(f"{base}/assets.jsonld"),
                "format": "dandi",
                "url": f"{ARCHIVE_URL}/dandiset/{dandiset_id}/{version}",
                "version": version,
                # The manifest does not list it.
                "files": [{"path": "dandiset.yaml", "url": versioned_url(f"{base}/dandiset.yaml")}],
            },
        ],
        "container": {"name": "nwb2bids", "image": image, "options": ["--cleanenv"]},
        "run": {
            "command": [
                "bash",
                f"code/{OPERATION.name}",
                f"sourcedata/{dandiset_id}",
                f"code/{CONFIG.name}",
                *([schema] if schema else []),
            ],
            "code": [OPERATION.name, CONFIG.name],
            # nwb2bids and the BIDS validator read plain files, through the mount.
            "stream": "mount",
        },
    }


def write_operation(*, specification: dict, directory: pathlib.Path) -> pathlib.Path:
    """Write the specification with the files it names, and return the specification's path."""
    directory.mkdir(parents=True, exist_ok=True)
    for file in (OPERATION, CONFIG):
        shutil.copyfile(file, directory / file.name)
    path = directory / "capsule.toml"
    path.write_text(generic_stamped_capsule.format_toml(specification))
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("dandiset_id", help="The six-digit identifier of the Dandiset.")
    parser.add_argument(
        "--image",
        required=True,
        help="What Apptainer runs: a SIF file, or a URL, of an image built from containers/nwb2bids/Dockerfile.",
    )
    parser.add_argument("--output", type=pathlib.Path, default=pathlib.Path("operation"), help="Where to write it.")
    parser.add_argument(
        "--schema",
        default=DEFAULT_SCHEMA,
        help="The BIDS schema to validate against, or 'bundled' for the validator's own.",
    )
    arguments = parser.parse_args(argv)
    specification = build_specification(
        dandiset_id=arguments.dandiset_id,
        image=arguments.image,
        schema=None if arguments.schema == "bundled" else arguments.schema,
    )
    path = write_operation(specification=specification, directory=arguments.output)
    generic_stamped_capsule.load_spec(path)
    print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
