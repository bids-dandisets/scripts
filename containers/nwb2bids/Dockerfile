# The image that capsule/convert_and_validate.sh runs in: nwb2bids and the BIDS validator.
#
# It needs nothing of DataLad or git-annex: generic-stamped-capsule mounts the Dandiset on the host
# and binds it into the container, where its files read as plain files.
#
#   docker build -t nwb2bids containers/nwb2bids
#   apptainer build nwb2bids.sif docker-daemon://nwb2bids:latest
#
# Not built in CI. Pin the two packages, and the base image by digest, before publishing it.

FROM python:3.13-slim

RUN pip install --no-cache-dir nwb2bids bids-validator-deno \
    && nwb2bids --help > /dev/null \
    && bids-validator-deno --version
