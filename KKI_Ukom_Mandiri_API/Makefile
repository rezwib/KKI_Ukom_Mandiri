IMAGE ?= ghcr.io/your-org/kkimandiri-api
TAG ?= latest
PLATFORM ?= linux/amd64
APP_NAME ?= rust-endpoint-template

.PHONY: build push run

build:
	docker build --platform $(PLATFORM) -t $(IMAGE):$(TAG) --build-arg APP_NAME=$(APP_NAME) .

push: build
	docker push $(IMAGE):$(TAG)

run:
	docker run --rm -p 3000:3000 --env-file .env $(IMAGE):$(TAG)
