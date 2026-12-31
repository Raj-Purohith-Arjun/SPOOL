PYTHON ?= python

.PHONY: proto dev test verify bench docker-build

proto:
	$(PYTHON) -m grpc_tools.protoc \
		-I./protos \
		--python_out=./app/grpc_server/generated \
		--grpc_python_out=./app/grpc_server/generated \
		./protos/assistant.proto
	sed -i.bak 's/^import assistant_pb2 as assistant__pb2/from . import assistant_pb2 as assistant__pb2/' ./app/grpc_server/generated/assistant_pb2_grpc.py
	rm -f ./app/grpc_server/generated/assistant_pb2_grpc.py.bak

dev:
	uvicorn app.gateway.main:app --host 0.0.0.0 --port 8000 --reload

test:
	$(PYTHON) -m pytest -q

verify: proto
	$(PYTHON) -m ruff check app/ tests/ bench/ examples/
	$(PYTHON) -m mypy app/cancel app/core app/gateway app/generation app/middleware app/producer app/sse app/store app/upstream app/grpc_server/__main__.py app/grpc_server/auth.py app/grpc_server/server.py tests/ bench/ examples/
	$(PYTHON) -m pytest tests/ -v

bench:
	$(PYTHON) -m bench.report

docker-build:
	docker build -t streaming-assistant-gateway:latest .
