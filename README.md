# scripts

The scripts used to populate contents of this organization.

## As a STAMPED capsule (a demonstration)

`scripts/make_capsule.py` describes the conversion and validation of one Dandiset as a capsule of [generic-stamped-capsule](https://github.com/CodyCBakerPhD/generic-stamped-capsule), which runs it with run records.
It is a demonstration of what the scripts above would become, and leaves them as they are.

```bash
pip install -r scripts/requirements-capsule.txt
python scripts/make_capsule.py 000006 --image nwb2bids.sif --output operation
generic-stamped-capsule execute operation/capsule.toml --capsule capsules/000006
```

The image is one built from [`containers/nwb2bids/Dockerfile`](containers/nwb2bids/Dockerfile): nwb2bids and the BIDS validator, and nothing else.
The host needs Apptainer and FUSE.

What the framework does in place of the scripts:

- **No fork, clone or push by hand.** The capsule is one DataLad dataset, which `--branch` and `--push` keep on a branch of a repository if wanted.
- **The Dandiset is minted, not downloaded.** Its S3 manifest is kept as the input of a run that registers every NWB file by its SHA-256 and S3 URL. nwb2bids and the validator then read the files through a datalad-fuse mount, which fetches only what they read.
- **Run records.** The minting and the conversion are each a `[DATALAD RUNCMD]` commit, with the command, the image and the inputs and outputs, so `datalad rerun` repeats them in any clone. duct records each run's resources in `logs/`.
- **Skipping what already ran.** A capsule whose last run succeeded on the same manifest, image and code is not run again.

The operation is [`scripts/capsule/convert_and_validate.sh`](scripts/capsule/convert_and_validate.sh): `nwb2bids convert --file-mode symlink` into `derivatives/bids/`, whose relative links resolve to the annexed files in any clone, then `bids-validator-deno` into `derivatives/validations/`.
On Dandiset 000044 (8 files, 73 GB), the whole capsule ran in under a minute, and held only its image and the manifest afterwards.
