#!/usr/bin/env bash
set -e

VERSION=0.0.2
IMAGE=ghcr.io/teiddy0207/pipevid-live-agg:$VERSION

docker build -f Dockerfile -t $IMAGE . --progress=plain

docker push $IMAGE

docker image rm $IMAGE
