.PHONY: up down clean watch verify test scale faults logs dist

up:
	docker compose up --build -d

down:
	docker compose down

clean:
	docker compose down -v

watch:
	docker compose --profile tools run --no-deps --rm verify python verify.py watch --api http://api:8080 --gateway http://gateway:7101

verify:
	docker compose --profile tools run --no-deps --rm verify

test:
	docker compose --profile test run --build --no-deps --rm tests

scale:
	docker compose up -d --scale consumer=6 --scale payouts=3 --scale reader=2 --no-recreate

faults:
	./scripts/faults.sh all

logs:
	docker compose logs -f --tail=100

dist:
	git archive --format=zip -o blueocean-submission.zip HEAD
