ENV        ?= dev
STACK      ?= geo-campaign-$(ENV)
REGION     ?= us-east-1
export PYTHONPATH := src

.PHONY: install data lint test validate simulate-dry deploy upload-reference simulate teardown

install:            ## install dev dependencies
	pip install -r requirements-dev.txt

data:               ## generate synthetic reference data locally
	python -m geo_campaign.reference_data --out data/reference

lint:
	ruff check . && ruff format --check . && cfn-lint template.yaml

test:
	pytest -q

validate: lint test ## everything CI runs

simulate-dry: data ## print events without touching AWS
	python -m geo_campaign.simulator --dry-run --duration 5 --rate 5

deploy:             ## build and deploy the stack
	sam build && sam deploy --stack-name $(STACK) --region $(REGION) \
	  --capabilities CAPABILITY_IAM --resolve-s3 --parameter-overrides Environment=$(ENV)

upload-reference: data ## push reference CSVs into the data lake
	python -m geo_campaign.reference_data --upload-bucket $$(aws cloudformation describe-stacks \
	  --stack-name $(STACK) --region $(REGION) --query "Stacks[0].Outputs[?OutputKey=='DataLakeBucketName'].OutputValue" --output text)

simulate: data       ## stream events into Kinesis (Ctrl-C to stop)
	python -m geo_campaign.simulator --region $(REGION) --duration 0 --stream-name $$(aws cloudformation describe-stacks \
	  --stack-name $(STACK) --region $(REGION) --query "Stacks[0].Outputs[?OutputKey=='EventStreamName'].OutputValue" --output text)

teardown:           ## empty the bucket, then delete the stack
	BUCKET=$$(aws cloudformation describe-stacks --stack-name $(STACK) --region $(REGION) \
	  --query "Stacks[0].Outputs[?OutputKey=='DataLakeBucketName'].OutputValue" --output text); \
	aws s3 rm s3://$$BUCKET --recursive && aws cloudformation delete-stack --stack-name $(STACK) --region $(REGION)
