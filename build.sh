#!/usr/bin/env bash
source ./util.sh

info_message "Installing dependencies"
uv sync --locked
source .venv/bin/activate

info_message "Generating gRPC Python bindings"
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. fintech.proto
