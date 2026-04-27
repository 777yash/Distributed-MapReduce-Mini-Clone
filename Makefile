.PHONY: proto build up down run client clean scale logs

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/mapreduce.proto

build:
	go build -o bin/coordinator ./coordinator/...
	go build -o bin/worker ./worker/...
	go build -o bin/client ./client/...

up:
	docker-compose up --build -d coordinator worker-1 worker-2 worker-3

down:
	docker-compose down

run: build
	@echo "Start coordinator in terminal 1:"
	@echo "  bin/coordinator --port 8080"
	@echo ""
	@echo "Start worker in terminal 2:"
	@echo "  bin/worker --coordinator localhost:8080 --job-type wordcount"
	@echo ""
	@echo "Submit job in terminal 3:"
	@echo "  bin/client --input data/input --job-type wordcount --reducers 3"

client:
	docker-compose --profile client run --rm client

clean:
	rm -rf bin/
	rm -rf output/
	rm -rf intermediate/
	docker-compose down --volumes --remove-orphans

scale:
	docker-compose up --build -d --scale worker=3

logs:
	docker-compose logs -f

logs-coordinator:
	docker-compose logs -f coordinator

logs-worker:
	docker-compose logs -f worker-1 worker-2 worker-3