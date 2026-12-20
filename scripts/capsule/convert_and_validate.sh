#!/bin/bash
# The whole operation of a bids-dandisets capsule: convert a Dandiset's NWB files to BIDS with
# nwb2bids, then validate the result with the BIDS validator.
#
# It runs INSIDE an image with nwb2bids and bids-validator-deno (containers/nwb2bids/Dockerfile).
# generic-stamped-capsule runs it with `datalad containers-run`, wrapped in duct, with the
# Dandiset's dataset as its input. That dataset was minted beforehand, in a run of its own, from the
# Dandiset's S3 manifest, and is mounted with datalad-fuse: every file reads as a plain file, whose
# content is fetched from S3 as it is read. Nothing is downloaded into the capsule.
#
# Usage: convert_and_validate.sh DANDISET_DIRECTORY CONFIG_FILE [SCHEMA]
#
#   1. Convert DANDISET_DIRECTORY into derivatives/bids/, with the NWB files linked rather than
#      copied. git records the links, which resolve in any clone to the annexed files beside them,
#      as long as they are relative: any absolute one is rewritten relative to the capsule.
#   2. Validate derivatives/bids/ with the BIDS validator, against SCHEMA when one is given (a URL
#      or a tag) and the validator's own schema otherwise, with CONFIG_FILE's issues to ignore.
#      The report goes to derivatives/validations/, as text and as JSON.

set -euo pipefail

DANDISET_DIRECTORY="$1"
CONFIG_FILE="$2"
SCHEMA="${3:-}"

BIDS_DIRECTORY="derivatives/bids"
VALIDATION_DIRECTORY="derivatives/validations"

# Apptainer binds the host's home directory, and the image's Python would otherwise also import
# what the host's user installed there.
export PYTHONNOUSERSITE=1

echo "=== Converting ${DANDISET_DIRECTORY} with nwb2bids ==="
# nwb2bids keeps its cache in ~/.nwb2bids, and its --cache-directory takes no directory (0.13.0),
# so it gets a home of its own rather than the host's, which Apptainer binds.
HOME="$(mktemp -d)" nwb2bids convert "$DANDISET_DIRECTORY" \
    --bids-directory "$BIDS_DIRECTORY" \
    --file-mode symlink

python - "$BIDS_DIRECTORY" "$PWD" <<'EOF'
import os
import pathlib
import sys

bids_directory, root = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
rewritten = 0
for link in sorted(path for path in bids_directory.rglob("*") if path.is_symlink()):
    target = pathlib.Path(os.readlink(link))
    if target.is_absolute() and target.is_relative_to(root):
        link.unlink()
        link.symlink_to(os.path.relpath(target, link.parent))
        rewritten += 1
print(f"Made {rewritten} links relative to the capsule.")
EOF

echo "=== Validating ${BIDS_DIRECTORY} ==="
mkdir -p "$VALIDATION_DIRECTORY"
schema=()
if [ -n "$SCHEMA" ]; then
    schema=(--schema "$SCHEMA")
fi
for format in text json_pp; do
    case "$format" in
        text) report="${VALIDATION_DIRECTORY}/bids_validation.txt" ;;
        json_pp) report="${VALIDATION_DIRECTORY}/bids_validation.json" ;;
    esac
    status=0
    bids-validator-deno --ignoreNiftiHeaders --max-rows -1 --verbose --format "$format" \
        "${schema[@]}" --config "$CONFIG_FILE" --outfile "$report" "$BIDS_DIRECTORY" || status=$?
    # The validator exits non-zero whenever it reports an issue, which is still a completed
    # validation, as update_bids_validations.py takes it: only a missing report is a failure.
    echo "bids-validator-deno (${format}) exited with ${status}"
    if [ ! -f "$report" ]; then
        echo "The BIDS validator wrote no report (exit code ${status})." >&2
        exit $(( status == 0 ? 1 : status ))
    fi
done
echo "=== Done ==="
