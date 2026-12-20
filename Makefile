ENV        ?= dev
STACK      ?= geo-campaign-$(ENV)
REGION     ?= us-east-1
JOB        ?= geo-campaign-$(ENV)-streaming
ENV_WG     ?= geo-campaign-$(ENV)
ENV_DB     ?= geo_campaign_$(ENV)
export PYTHONPATH := src
export AWS_PAGER :=
GITHUB_REPO      ?= bigcatego/geo-campaign
BOOTSTRAP_PARAMS ?=
PARAMS     ?=
DATE       ?= $(shell date -u +%F)

# stack_output,<OutputKey>: read a CloudFormation output of the deployed stack
stack_output = $(shell aws cloudformation describe-stacks --stack-name $(STACK) --region $(REGION) \
  --query "Stacks[0].Outputs[?OutputKey=='$(1)'].OutputValue" --output text)

.PHONY: install install-spark data lint test validate simulate-dry deploy upload-script \
  upload-reference simulate glue-start glue-stop glue-status check offers lambda-logs dlq batch-run batch-status batch-results teardown alarms dashboard-url watchdog-run bootstrap-cicd cicd-outputs smoke-test demo-reset

install:            ## install dev dependencies
	pip install -r requirements-dev.txt

install-spark:      ## optional: run the Spark transform tests locally (needs Java 11/17/21)
	pip install -r requirements-spark.txt

data:               ## generate synthetic reference data locally
	python -m geo_campaign.reference_data --out data/reference

lint:
	ruff check . && ruff format --check . && cfn-lint template.yaml bootstrap/github-oidc.yaml

test:
	pytest -q

validate: lint test ## everything CI runs

simulate-dry: data  ## print events without touching AWS
	python -m geo_campaign.simulator --dry-run --duration 5 --rate 5

deploy:             ## deploy (optional: EMAIL=you@example.com PARAMS="MonthlyBudgetUsd=10"), then upload the Glue script
	@# No `sam build`: nothing to compile, and it would demand a local Python matching the Lambda runtime.
	@# --template-file is explicit so a stale .aws-sam/build template is never deployed.
	sam deploy --template-file template.yaml --stack-name $(STACK) --region $(REGION) \
	  --capabilities CAPABILITY_IAM --resolve-s3 --no-fail-on-empty-changeset \
	  --parameter-overrides Environment=$(ENV) $(if $(EMAIL),NotificationEmail=$(EMAIL) AlertEmail=$(EMAIL)) $(PARAMS)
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

offers:             ## offers by status (SENT / SUPPRESSED_CAP) in the offers table
	@T=$(call stack_output,OffersTableName); for S in SENT SUPPRESSED_CAP PENDING; do \
	  printf "%s: " $$S; aws dynamodb scan --table-name $$T --region $(REGION) --select COUNT \
	  --filter-expression "#s = :s" --expression-attribute-names '{"#s":"status"}' \
	  --expression-attribute-values "{\":s\":{\"S\":\"$$S\"}}" --query Count --output text; done

lambda-logs:        ## follow the campaign Lambda logs
	aws logs tail /aws/lambda/geo-campaign-$(ENV)-campaign --region $(REGION) --since 10m --follow

dlq:                ## messages waiting in the dead-letter queue (should be 0)
	aws sqs get-queue-attributes --queue-url $(call stack_output,CampaignDlqUrl) --region $(REGION) \
	  --attribute-names ApproximateNumberOfMessages --query Attributes --output text

batch-run:          ## run the daily batch for DATE (default: today UTC), e.g. make batch-run DATE=2026-12-17
	aws stepfunctions start-execution --region $(REGION) --state-machine-arn $(call stack_output,BatchStateMachineArn) \
	  --input '{"report_date":"$(DATE)"}' --query executionArn --output text

batch-status:       ## last 3 batch executions
	aws stepfunctions list-executions --region $(REGION) --state-machine-arn $(call stack_output,BatchStateMachineArn) \
	  --max-results 3 --query "executions[].{name:name,status:status,started:startDate,stopped:stopDate}" --output yaml

batch-results:      ## show the summary tables for DATE
	@for Q in "SELECT * FROM daily_quality WHERE dt = DATE '$(DATE)'" \
	  "SELECT * FROM daily_store_summary WHERE dt = DATE '$(DATE)' ORDER BY zone_events DESC" \
	  "SELECT * FROM daily_segment_summary WHERE dt = DATE '$(DATE)' ORDER BY events DESC"; do \
	  echo; echo "> $$Q"; python -m geo_campaign.athena_query --region $(REGION) --workgroup $(ENV_WG) --database $(ENV_DB) "$$Q"; done

alarms:             ## state of every alarm in this stack (OK / ALARM / INSUFFICIENT_DATA)
	aws cloudwatch describe-alarms --region $(REGION) --alarm-name-prefix geo-campaign-$(ENV)- \
	  --query "MetricAlarms[].{alarm:AlarmName,state:StateValue}" --output yaml

dashboard-url:      ## print the CloudWatch dashboard URL
	@echo $(call stack_output,DashboardUrl)

watchdog-run:       ## run the Glue cost-guard now (stops streaming runs older than MaxStreamingHours)
	aws lambda invoke --region $(REGION) --function-name $(call stack_output,WatchdogFunctionName) /tmp/watchdog.json >/dev/null && cat /tmp/watchdog.json && echo

bootstrap-cicd:     ## one-time per environment (needs admin credentials): create the GitHub OIDC roles
	aws cloudformation deploy --template-file bootstrap/github-oidc.yaml --stack-name geo-campaign-cicd-$(ENV) \
	  --region $(REGION) --capabilities CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset \
	  --parameter-overrides Environment=$(ENV) GitHubRepo=$(GITHUB_REPO) $(BOOTSTRAP_PARAMS)
	@$(MAKE) --no-print-directory cicd-outputs ENV=$(ENV) REGION=$(REGION)

cicd-outputs:       ## the values to store as GitHub variables (see docs/ci-cd-setup.md)
	@aws cloudformation describe-stacks --stack-name geo-campaign-cicd-$(ENV) --region $(REGION) \
	  --query "Stacks[0].Outputs[].[OutputKey,OutputValue]" --output text

smoke-test:         ## run the post-deploy checks against the deployed stack
	python -m geo_campaign.smoke_test --stack $(STACK) --region $(REGION)

demo-reset:         ## dev only: empty the flagged and offers tables so a demo produces fresh offers
	python -m geo_campaign.demo_reset --env dev --region $(REGION)

teardown: glue-stop ## stop the job, empty the bucket, delete the stack
	aws s3 rm s3://$(call stack_output,DataLakeBucketName) --recursive --region $(REGION)
	aws cloudformation delete-stack --stack-name $(STACK) --region $(REGION)
