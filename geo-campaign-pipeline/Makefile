ENV        ?= dev
STACK      ?= geo-campaign-$(ENV)
REGION     ?= us-east-1
JOB        ?= geo-campaign-$(ENV)-streaming
export PYTHONPATH := src
export AWS_PAGER :=

# stack_output,<OutputKey>: read a CloudFormation output of the deployed stack
stack_output = $(shell aws cloudformation describe-stacks --stack-name $(STACK) --region $(REGION) \
  --query "Stacks[0].Outputs[?OutputKey=='$(1)'].OutputValue" --output text)

.PHONY: install install-spark data lint test validate simulate-dry deploy upload-script \
  upload-reference simulate glue-start glue-stop glue-status check teardown

install:            ## install dev dependencies
	pip install -r requirements-dev.txt

install-spark:      ## optional: run the Spark transform tests locally (needs Java 11/17/21)
	pip install -r requirements-spark.txt

data:               ## generate synthetic reference data locally
	python -m geo_campaign.reference_data --out data/reference

lint:
	ruff check . && ruff format --check . && cfn-lint template.yaml

test:
	pytest -q

validate: lint test ## everything CI runs

simulate-dry: data  ## print events without touching AWS
	python -m geo_campaign.simulator --dry-run --duration 5 --rate 5

deploy:             ## build and deploy the stack, then upload the Glue script
	sam build && sam deploy --stack-name $(STACK) --region $(REGION) \
	  --capabilities CAPABILITY_IAM --resolve-s3 --parameter-overrides Environment=$(ENV)
	$(MAKE) upload-script ENV=$(ENV) REGION=$(REGION)

upload-script:      ## push glue/streaming_job.py to the data lake
	aws s3 cp glue/streaming_job.py s3://$(call stack_output,DataLakeBucketName)/glue-scripts/streaming_job.py --region $(REGION)

upload-reference: data ## push reference CSVs into the data lake
	python -m geo_campaign.reference_data --upload-bucket $(call stack_output,DataLakeBucketName)

simulate: data      ## stream events into Kinesis (Ctrl-C to stop)
	python -m geo_campaign.simulator --region $(REGION) --duration 0 --stream-name $(call stack_output,EventStreamName)

glue-start:         ## start the streaming job (billed per second until stopped!)
	aws glue start-job-run --job-name $(JOB) --region $(REGION)

glue-stop:          ## stop any running streaming job
	@RUN=$$(aws glue get-job-runs --job-name $(JOB) --region $(REGION) \
	  --query "JobRuns[?JobRunState=='RUNNING'].Id" --output text 2>/dev/null); \
	if [ -n "$$RUN" ]; then aws glue batch-stop-job-run --job-name $(JOB) --job-run-ids $$RUN --region $(REGION); \
	else echo "no running job"; fi

glue-status:        ## last 3 runs of the streaming job
	aws glue get-job-runs --job-name $(JOB) --region $(REGION) --max-items 3 \
	  --query "JobRuns[].{id:Id,state:JobRunState,started:StartedOn,error:ErrorMessage}" --output yaml

check:              ## what has landed in S3 and DynamoDB
	aws s3 ls s3://$(call stack_output,DataLakeBucketName)/enriched/ --recursive --summarize | tail -2
	aws s3 ls s3://$(call stack_output,DataLakeBucketName)/quarantine/ --recursive --summarize | tail -2
	aws dynamodb scan --table-name $(call stack_output,FlaggedCustomersTableName) --select COUNT --region $(REGION)

teardown: glue-stop ## stop the job, empty the bucket, delete the stack
	aws s3 rm s3://$(call stack_output,DataLakeBucketName) --recursive --region $(REGION)
	aws cloudformation delete-stack --stack-name $(STACK) --region $(REGION)
