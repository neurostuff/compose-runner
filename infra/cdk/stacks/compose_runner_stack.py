from __future__ import annotations

import aws_cdk as cdk
from aws_cdk import (
    Duration,
    RemovalPolicy,
    Stack,
    aws_ec2 as ec2,
    aws_ecr as ecr,
    aws_ecs as ecs,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_logs as logs,
    aws_s3 as s3,
    aws_stepfunctions as sfn,
    aws_stepfunctions_tasks as tasks,
)
from constructs import Construct


class ComposeRunnerStack(Stack):
    """Provision Step Functions + ECS infrastructure for compose-runner workflows."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        ecs_image_repository: ecr.IRepository,
        lambda_image_repository: ecr.IRepository,
        **kwargs: object,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Context configuration with sensible defaults.
        results_bucket_name = self.node.try_get_context("resultsBucketName")
        results_prefix = self.node.try_get_context("resultsPrefix") or "compose-runner/results"
        submit_memory_size = int(self.node.try_get_context("submitMemorySize") or 512)
        submit_timeout_seconds = int(self.node.try_get_context("submitTimeoutSeconds") or 30)
        status_memory_size = int(self.node.try_get_context("statusMemorySize") or 512)
        status_timeout_seconds = int(self.node.try_get_context("statusTimeoutSeconds") or 30)
        poll_memory_size = int(self.node.try_get_context("pollMemorySize") or 512)
        poll_timeout_seconds = int(self.node.try_get_context("pollTimeoutSeconds") or 30)
        poll_lookback_ms = int(self.node.try_get_context("pollLookbackMs") or 3600000)
        monthly_spend_limit_usd = float(self.node.try_get_context("monthlySpendLimit") or 100)

        task_cpu = int(self.node.try_get_context("taskCpu") or 4096)
        task_memory_mib = int(self.node.try_get_context("taskMemoryMiB") or 30720)
        task_ephemeral_storage_gib = int(self.node.try_get_context("taskEphemeralStorageGiB") or 20)
        task_cpu_large = int(self.node.try_get_context("taskCpuLarge") or 16384)
        task_memory_large_mib = int(self.node.try_get_context("taskMemoryLargeMiB") or 65536)
        state_machine_timeout_seconds = int(self.node.try_get_context("stateMachineTimeoutSeconds") or 32400)

        if task_cpu_large >= 16384 and task_memory_large_mib < 32768:
            raise ValueError("taskMemoryLargeMiB must be at least 32768 MiB for 16 vCPU tasks.")

        project_version = self.node.try_get_context("composeRunnerVersion")
        if not project_version:
            raise ValueError(
                "composeRunnerVersion context value is required. "
                "Pass it via `cdk deploy -c composeRunnerVersion=<version>`."
            )
        if submit_memory_size > 3008:
            raise ValueError(
                "submitMemorySize cannot exceed 3008 MB when using the Python 3.13 Lambda runtime. "
                "Pass a smaller value via `-c submitMemorySize=<mb>` or adjust the default."
            )

        # Bucket for storing workflow artifacts.
        if results_bucket_name:
            results_bucket = s3.Bucket.from_bucket_name(
                self, "ComposeRunnerResultsBucket", results_bucket_name
            )
        else:
            results_bucket = s3.Bucket(
                self,
                "ComposeRunnerResults",
                block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
                encryption=s3.BucketEncryption.S3_MANAGED,
                enforce_ssl=True,
                lifecycle_rules=[
                    s3.LifecycleRule(
                        id="TransitionResultsToIntelligentTiering",
                        transitions=[
                            s3.Transition(
                                storage_class=s3.StorageClass.INTELLIGENT_TIERING,
                                transition_after=Duration.days(0),
                            )
                        ],
                    )
                ],
                versioned=True,
                removal_policy=RemovalPolicy.RETAIN,
            )

        # Networking for ECS tasks (public subnets with internet access).
        vpc = ec2.Vpc(
            self,
            "ComposeRunnerVpc",
            max_azs=2,
            nat_gateways=0,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="Public",
                    subnet_type=ec2.SubnetType.PUBLIC,
                    cidr_mask=24,
                )
            ],
        )

        task_security_group = ec2.SecurityGroup(
            self,
            "ComposeRunnerTaskSecurityGroup",
            vpc=vpc,
            allow_all_outbound=True,
            description="Allow outbound internet access for compose-runner tasks.",
        )

        cluster = ecs.Cluster(self, "ComposeRunnerCluster", vpc=vpc)

        task_log_group = logs.LogGroup(
            self,
            "ComposeRunnerTaskLogGroup",
            retention=logs.RetentionDays.ONE_MONTH,
            removal_policy=RemovalPolicy.RETAIN,
        )

        task_definition_kwargs: dict[str, object] = {
            "cpu": task_cpu,
            "memory_limit_mib": task_memory_mib,
        }
        task_definition_large_kwargs: dict[str, object] = {
            "cpu": task_cpu_large,
            "memory_limit_mib": task_memory_large_mib,
        }
        if task_ephemeral_storage_gib > 20:
            task_definition_kwargs["ephemeral_storage_gib"] = task_ephemeral_storage_gib
            task_definition_large_kwargs["ephemeral_storage_gib"] = task_ephemeral_storage_gib

        task_definition = ecs.FargateTaskDefinition(
            self,
            "ComposeRunnerTaskDefinition",
            **task_definition_kwargs,
        )

        task_definition_large = ecs.FargateTaskDefinition(
            self,
            "ComposeRunnerLargeTaskDefinition",
            **task_definition_large_kwargs,
        )

        container_environment = {
            "RESULTS_BUCKET": results_bucket.bucket_name,
            "RESULTS_PREFIX": results_prefix,
            "DELETE_TMP": "true",
        }

        container = task_definition.add_container(
            "ComposeRunnerContainer",
            image=ecs.ContainerImage.from_ecr_repository(
                ecs_image_repository,
                tag=project_version,
            ),
            entry_point=["python", "-m", "compose_runner.ecs_task"],
            logging=ecs.LogDriver.aws_logs(
                log_group=task_log_group,
                stream_prefix="compose-runner",
            ),
            environment=container_environment,
        )

        container_large = task_definition_large.add_container(
            "ComposeRunnerLargeContainer",
            image=ecs.ContainerImage.from_ecr_repository(
                ecs_image_repository,
                tag=project_version,
            ),
            entry_point=["python", "-m", "compose_runner.ecs_task"],
            logging=ecs.LogDriver.aws_logs(
                log_group=task_log_group,
                stream_prefix="compose-runner",
            ),
            environment=container_environment,
        )

        results_bucket.grant_read_write(task_definition.task_role)
        results_bucket.grant_read_write(task_definition_large.task_role)

        container_env_overrides = [
            tasks.TaskEnvironmentVariable(
                name="ARTIFACT_PREFIX", value=sfn.JsonPath.string_at("$.artifact_prefix")
            ),
            tasks.TaskEnvironmentVariable(
                name="META_ANALYSIS_ID", value=sfn.JsonPath.string_at("$.meta_analysis_id")
            ),
            tasks.TaskEnvironmentVariable(
                name="ENVIRONMENT", value=sfn.JsonPath.string_at("$.environment")
            ),
            tasks.TaskEnvironmentVariable(name="NSC_KEY", value=sfn.JsonPath.string_at("$.nsc_key")),
            tasks.TaskEnvironmentVariable(name="NV_KEY", value=sfn.JsonPath.string_at("$.nv_key")),
            tasks.TaskEnvironmentVariable(name="NO_UPLOAD", value=sfn.JsonPath.string_at("$.no_upload")),
            tasks.TaskEnvironmentVariable(name="N_CORES", value=sfn.JsonPath.string_at("$.n_cores")),
            tasks.TaskEnvironmentVariable(
                name="RESULTS_BUCKET", value=sfn.JsonPath.string_at("$.results.bucket")
            ),
            tasks.TaskEnvironmentVariable(
                name="RESULTS_PREFIX", value=sfn.JsonPath.string_at("$.results.prefix")
            ),
        ]

        run_task_standard = tasks.EcsRunTask(
            self,
            "RunFargateJob",
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            cluster=cluster,
            task_definition=task_definition,
            launch_target=tasks.EcsFargateLaunchTarget(
                platform_version=ecs.FargatePlatformVersion.LATEST
            ),
            assign_public_ip=True,
            security_groups=[task_security_group],
            subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            container_overrides=[
                tasks.ContainerOverride(
                    container_definition=container,
                    environment=container_env_overrides,
                )
            ],
            # The whole ECS task description: SummarizeRun keeps only the
            # fields that say why the task stopped for the execution output.
            result_path="$.ecs",
        )

        run_task_large = tasks.EcsRunTask(
            self,
            "RunFargateJobLarge",
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            cluster=cluster,
            task_definition=task_definition_large,
            launch_target=tasks.EcsFargateLaunchTarget(
                platform_version=ecs.FargatePlatformVersion.LATEST
            ),
            assign_public_ip=True,
            security_groups=[task_security_group],
            subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            container_overrides=[
                tasks.ContainerOverride(
                    container_definition=container_large,
                    environment=container_env_overrides,
                )
            ],
            # The whole ECS task description: SummarizeRun keeps only the
            # fields that say why the task stopped for the execution output.
            result_path="$.ecs",
        )

        run_task_standard.add_retry(
            errors=["States.ALL"],
            interval=Duration.seconds(30),
            backoff_rate=2.0,
            max_attempts=2,
        )

        run_task_large.add_retry(
            errors=["States.ALL"],
            interval=Duration.seconds(30),
            backoff_rate=2.0,
            max_attempts=2,
        )

        def lambda_image_code(handler: str | None = None) -> lambda_.DockerImageCode:
            kwargs: dict[str, object] = {
                "repository": lambda_image_repository,
                "tag_or_digest": project_version,
            }
            if handler is not None:
                kwargs["cmd"] = [handler]
            return lambda_.DockerImageCode.from_ecr(**kwargs)

        cost_check_code = lambda_image_code("compose_runner.aws_lambda.cost_check_handler.handler")

        cost_check_function = lambda_.DockerImageFunction(
            self,
            "ComposeRunnerCostCheck",
            code=cost_check_code,
            memory_size=256,
            timeout=Duration.seconds(15),
            environment={
                "COST_LIMIT_USD": str(monthly_spend_limit_usd),
            },
            description="Blocks executions when monthly spend exceeds the configured limit.",
        )
        cost_check_function.add_to_role_policy(
            iam.PolicyStatement(
                actions=["ce:GetCostAndUsage"],
                resources=["*"],
            )
        )

        # The execution output and a failed execution's cause are kept in Step
        # Functions history and returned by DescribeExecution, so both are built
        # by run_summary: why the run ended (ECS StopCode/StoppedReason, each
        # container's ExitCode/Reason, the Step Functions Error/Cause) with
        # ARNs, network details, the container environment and the image path
        # left out. The result URL is in metadata.json, served by the status
        # handler.
        summary_function = lambda_.DockerImageFunction(
            self,
            "ComposeRunnerSummary",
            code=lambda_image_code("compose_runner.aws_lambda.run_summary.handler"),
            memory_size=256,
            timeout=Duration.seconds(15),
            description="Summarizes a compose-runner execution without infrastructure details.",
        )

        run_fields = {
            "artifact_prefix.$": "$.artifact_prefix",
            "meta_analysis_id.$": "$.meta_analysis_id",
            "environment.$": "$.environment",
            "task_size.$": "$.task_size",
        }

        summarize_run = tasks.LambdaInvoke(
            self,
            "SummarizeRun",
            lambda_function=summary_function,
            payload=sfn.TaskInput.from_object({**run_fields, "ecs.$": "$.ecs"}),
            payload_response_only=True,
        )
        # The meta-analysis finished: if the summary cannot be made, end with
        # the run fields alone rather than failing a completed run.
        summarize_run.add_catch(
            sfn.Pass(self, "ComposeRunnerOutput", parameters=run_fields),
            errors=["States.ALL"],
            result_path=sfn.JsonPath.DISCARD,
        )

        # A failed RUN_JOB task's error cause is the whole ECS task description,
        # and a failed Lambda's is its error message. Failures are summarized
        # into the execution's cause, as JSON, before the execution fails.
        summarize_failure = tasks.LambdaInvoke(
            self,
            "SummarizeFailure",
            lambda_function=summary_function,
            payload=sfn.TaskInput.from_object({**run_fields, "failure.$": "$.failure"}),
            payload_response_only=True,
            result_path="$.summary",
        )
        summarize_failure.add_catch(
            sfn.Fail(
                self,
                "ComposeRunnerFailedUnsummarized",
                error="ComposeRunnerFailed",
                cause="The meta-analysis run failed. See the job logs for the error.",
            ),
            errors=["States.ALL"],
            result_path=sfn.JsonPath.DISCARD,
        )
        summarize_failure.next(
            sfn.Fail(
                self,
                "ComposeRunnerFailed",
                error="ComposeRunnerFailed",
                cause_path=sfn.JsonPath.json_to_string(sfn.JsonPath.object_at("$.summary")),
            )
        )

        for run_task in (run_task_standard, run_task_large):
            run_task.add_catch(
                summarize_failure,
                errors=["States.ALL"],
                result_path="$.failure",
            )

        task_selection = sfn.Choice(
            self,
            "SelectFargateTask",
        ).when(
            sfn.Condition.string_equals("$.task_size", "large"),
            run_task_large.next(summarize_run),
        ).otherwise(
            run_task_standard.next(summarize_run)
        )

        cost_limit_exceeded = sfn.Fail(
            self,
            "CostLimitExceeded",
            cause="Monthly spend limit exceeded.",
            error="CostLimitExceeded",
        )

        # The cost check returns status ERROR, with allowed false, when Cost
        # Explorer cannot be read: that is not a spend limit being reached.
        cost_check_failed = sfn.Fail(
            self,
            "CostCheckFailed",
            error="CostCheckFailed",
            cause="The monthly spend check could not be completed.",
        )

        enforce_cost_limit = (
            sfn.Choice(self, "EnforceMonthlyCostLimit")
            .when(
                sfn.Condition.string_equals("$.cost_check.Payload.status", "ERROR"),
                cost_check_failed,
            )
            .when(
                sfn.Condition.boolean_equals("$.cost_check.Payload.allowed", False),
                cost_limit_exceeded,
            )
            .otherwise(task_selection)
        )

        cost_check_step = tasks.LambdaInvoke(
            self,
            "CheckMonthlyCost",
            lambda_function=cost_check_function,
            payload=sfn.TaskInput.from_object({"stateInput.$": "$"}),
            result_path="$.cost_check",
        )
        cost_check_step.add_catch(
            summarize_failure,
            errors=["States.ALL"],
            result_path="$.failure",
        )

        definition_chain = cost_check_step.next(enforce_cost_limit)

        state_machine = sfn.StateMachine(
            self,
            "ComposeRunnerStateMachine",
            definition_body=sfn.DefinitionBody.from_chainable(definition_chain),
            timeout=Duration.seconds(state_machine_timeout_seconds),
        )

        # Lambda image shared across handlers.
        lambda_code = lambda_image_code()

        submit_function = lambda_.DockerImageFunction(
            self,
            "ComposeRunnerSubmit",
            code=lambda_code,
            memory_size=submit_memory_size,
            timeout=Duration.seconds(submit_timeout_seconds),
            environment={
                "STATE_MACHINE_ARN": state_machine.state_machine_arn,
                "RESULTS_BUCKET": results_bucket.bucket_name,
                "RESULTS_PREFIX": results_prefix,
            },
            description="Starts compose-runner Step Functions executions.",
        )
        state_machine.grant_start_execution(submit_function)

        submit_function_url = submit_function.add_function_url(
            auth_type=lambda_.FunctionUrlAuthType.NONE,
        )

        status_code = lambda_image_code("compose_runner.aws_lambda.status_handler.handler")

        status_function = lambda_.DockerImageFunction(
            self,
            "ComposeRunnerStatus",
            code=status_code,
            memory_size=status_memory_size,
            timeout=Duration.seconds(status_timeout_seconds),
            environment={
                "RESULTS_BUCKET": results_bucket.bucket_name,
                "RESULTS_PREFIX": results_prefix,
            },
            description="Reports Step Functions execution status and metadata.",
        )
        state_machine.grant_read(status_function)
        results_bucket.grant_read(status_function)

        status_function_url = status_function.add_function_url(
            auth_type=lambda_.FunctionUrlAuthType.NONE,
        )

        poll_code = lambda_image_code("compose_runner.aws_lambda.log_poll_handler.handler")

        poll_function = lambda_.DockerImageFunction(
            self,
            "ComposeRunnerLogPoller",
            code=poll_code,
            memory_size=poll_memory_size,
            timeout=Duration.seconds(poll_timeout_seconds),
            environment={
                "RUNNER_LOG_GROUP": task_log_group.log_group_name,
                "DEFAULT_LOOKBACK_MS": str(poll_lookback_ms),
            },
            description="Retrieves compose-runner ECS logs for a job ID.",
        )

        task_log_group.grant_read(poll_function)
        poll_function.add_to_role_policy(
            iam.PolicyStatement(
                actions=["logs:FilterLogEvents"],
                resources=[task_log_group.log_group_arn],
            )
        )

        poll_function_url = poll_function.add_function_url(
            auth_type=lambda_.FunctionUrlAuthType.NONE,
        )

        results_code = lambda_image_code("compose_runner.aws_lambda.results_handler.handler")

        results_function = lambda_.DockerImageFunction(
            self,
            "ComposeRunnerResultsFetcher",
            code=results_code,
            memory_size=512,
            timeout=Duration.seconds(30),
            environment={
                "RESULTS_BUCKET": results_bucket.bucket_name,
                "RESULTS_PREFIX": results_prefix,
            },
            description="Provides presigned URLs for compose-runner artifacts in S3.",
        )

        results_bucket.grant_read(results_function)

        results_function_url = results_function.add_function_url(
            auth_type=lambda_.FunctionUrlAuthType.NONE,
        )

        # Stack outputs for convenience.
        cdk.CfnOutput(self, "ComposeRunnerSubmitFunctionName", value=submit_function.function_name)
        cdk.CfnOutput(self, "ComposeRunnerSubmitFunctionUrl", value=submit_function_url.url)
        cdk.CfnOutput(self, "ComposeRunnerStatusFunctionName", value=status_function.function_name)
        cdk.CfnOutput(self, "ComposeRunnerStatusFunctionUrl", value=status_function_url.url)
        cdk.CfnOutput(self, "ComposeRunnerLogPollerFunctionName", value=poll_function.function_name)
        cdk.CfnOutput(self, "ComposeRunnerLogPollerFunctionUrl", value=poll_function_url.url)
        cdk.CfnOutput(self, "ComposeRunnerResultsFunctionName", value=results_function.function_name)
        cdk.CfnOutput(self, "ComposeRunnerResultsFunctionUrl", value=results_function_url.url)
        cdk.CfnOutput(self, "ComposeRunnerResultsBucketName", value=results_bucket.bucket_name)
        cdk.CfnOutput(
            self,
            "ComposeRunnerEcsImageRepositoryName",
            value=ecs_image_repository.repository_name,
        )
        cdk.CfnOutput(
            self,
            "ComposeRunnerLambdaImageRepositoryName",
            value=lambda_image_repository.repository_name,
        )
        cdk.CfnOutput(self, "ComposeRunnerImageTag", value=project_version)
        cdk.CfnOutput(self, "ComposeRunnerStateMachineArn", value=state_machine.state_machine_arn)
        cdk.CfnOutput(self, "ComposeRunnerTaskLogGroupName", value=task_log_group.log_group_name)
