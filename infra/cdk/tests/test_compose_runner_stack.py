from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

try:
    import aws_cdk as cdk
    from aws_cdk.assertions import Template
except ModuleNotFoundError:
    cdk = None
    Template = None

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
# The repository root, for the summary handler the state machine invokes.
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from compose_runner.aws_lambda import run_summary  # noqa: E402

if cdk is not None:
    from stacks import ComposeRunnerImageRepositoriesStack, ComposeRunnerStack


@unittest.skipIf(cdk is None, "aws_cdk is not installed in this test environment")
class ComposeRunnerStackImageConfigTest(unittest.TestCase):
    def test_stack_uses_explicit_ecr_repositories(self) -> None:
        app = cdk.App(context={"composeRunnerVersion": "0.7.8"})

        image_repositories_stack = ComposeRunnerImageRepositoriesStack(
            app,
            "ComposeRunnerImageRepositoriesStack",
            env=cdk.Environment(account="631329474511", region="us-east-1"),
        )

        stack = ComposeRunnerStack(
            app,
            "ComposeRunnerStack",
            ecs_image_repository=image_repositories_stack.ecs_image_repository,
            lambda_image_repository=image_repositories_stack.lambda_image_repository,
            env=cdk.Environment(account="631329474511", region="us-east-1"),
        )

        repositories_template_json = json.dumps(Template.from_stack(image_repositories_stack).to_json())
        app_template_json = json.dumps(Template.from_stack(stack).to_json())

        self.assertIn("compose-runner-ecs", repositories_template_json)
        self.assertIn("compose-runner-lambda", repositories_template_json)
        self.assertIn("Keep only the latest 2 tagged images.", repositories_template_json)
        self.assertIn("LambdaECRImageRetrievalPolicy", repositories_template_json)

        self.assertIn("0.7.8", app_template_json)
        self.assertIn("ComposeRunnerImageRepositoriesStack:ExportsOutputRef", app_template_json)
        self.assertIn("TransitionResultsToIntelligentTiering", app_template_json)
        self.assertIn("INTELLIGENT_TIERING", app_template_json)
        self.assertNotIn("cdk-hnb659fds-container-assets", app_template_json)
        self.assertNotIn("AssetParameters", app_template_json)

    def test_cloud_assembly_does_not_include_docker_image_assets(self) -> None:
        with tempfile.TemporaryDirectory() as output_dir:
            app = cdk.App(
                context={"composeRunnerVersion": "0.7.8"},
                outdir=output_dir,
            )

            image_repositories_stack = ComposeRunnerImageRepositoriesStack(
                app,
                "ComposeRunnerImageRepositoriesStack",
                env=cdk.Environment(account="631329474511", region="us-east-1"),
            )

            ComposeRunnerStack(
                app,
                "ComposeRunnerStack",
                ecs_image_repository=image_repositories_stack.ecs_image_repository,
                lambda_image_repository=image_repositories_stack.lambda_image_repository,
                env=cdk.Environment(account="631329474511", region="us-east-1"),
            )

            app.synth()

            with open(f"{output_dir}/ComposeRunnerStack.assets.json", encoding="utf-8") as manifest_file:
                assets_manifest = json.load(manifest_file)

            self.assertEqual(assets_manifest.get("dockerImages", {}), {})


def _state_machine_definition(template: dict) -> dict:
    """The state machine's ASL, with CloudFormation tokens as placeholders."""
    machines = [
        resource
        for resource in template["Resources"].values()
        if resource["Type"] == "AWS::StepFunctions::StateMachine"
    ]
    assert len(machines) == 1
    definition = machines[0]["Properties"]["DefinitionString"]
    if isinstance(definition, dict):
        parts = definition["Fn::Join"][1]
        definition = "".join(part if isinstance(part, str) else "TOKEN" for part in parts)
    return json.loads(definition)


def _apply_result_path(state_input: dict, result_path, result) -> dict:
    """Step Functions ResultPath for the forms this machine uses."""
    if result_path is None:
        return dict(state_input)
    if result_path == "$":
        return result
    assert result_path.startswith("$.") and "." not in result_path[2:]
    return {**state_input, result_path[2:]: result}


def _apply_parameters(parameters: dict, state_input: dict) -> dict:
    output = {}
    for key, value in parameters.items():
        if key.endswith(".$"):
            assert value.startswith("$.") and "." not in value[2:]
            output[key[:-2]] = state_input[value[2:]]
        else:
            output[key] = value
    return output


ACCOUNT_ID = "123456789012"
BUCKET = "composerunnerstack-composerunnerresults-abc123"
IMAGE = f"{ACCOUNT_ID}.dkr.ecr.us-east-1.amazonaws.com/compose-runner-ecs:0.7.8"
OOM_REASON = "OutOfMemoryError: Container killed due to memory usage"

# The input the submit Lambda starts an execution with.
EXECUTION_INPUT = {
    "artifact_prefix": "0b6f7f0e-6f4e-4d8e-9a59-3f0c1f3a9c11",
    "meta_analysis_id": "pFGy6g3LRo9x",
    "environment": "production",
    "no_upload": "false",
    "results": {"bucket": BUCKET, "prefix": "compose-runner/results"},
    "task_size": "standard",
    "n_cores": "",
    "nsc_key": "",
    "nv_key": "",
}


def _ecs_task(exit_code: int, reason: str | None = None) -> dict:
    """A RUN_JOB result (the ECS task description), abridged."""
    container = {
        "Name": "ComposeRunnerContainer",
        "Image": IMAGE,
        "ExitCode": exit_code,
        "ContainerArn": f"arn:aws:ecs:us-east-1:{ACCOUNT_ID}:container/c1",
        "NetworkInterfaces": [{"PrivateIpv4Address": "10.0.1.23"}],
    }
    if reason:
        container["Reason"] = reason
    return {
        "Attachments": [
            {
                "Details": [
                    {"Name": "subnetId", "Value": "subnet-0a1b2c3d4e5f60718"},
                    {"Name": "networkInterfaceId", "Value": "eni-0123456789abcdef0"},
                    {"Name": "privateIPv4Address", "Value": "10.0.1.23"},
                ]
            }
        ],
        "TaskArn": f"arn:aws:ecs:us-east-1:{ACCOUNT_ID}:task/ComposeRunner/abc",
        "Containers": [container],
        "StopCode": "EssentialContainerExited",
        "StoppedReason": "Essential container in task exited",
        "Overrides": {
            "ContainerOverrides": [
                {
                    "Environment": [
                        {"Name": "NSC_KEY", "Value": ""},
                        {"Name": "NV_KEY", "Value": ""},
                        {"Name": "RESULTS_BUCKET", "Value": BUCKET},
                    ]
                }
            ]
        },
    }


FORBIDDEN = (
    ACCOUNT_ID,
    BUCKET,
    "arn:aws",
    "amazonaws.com",
    "subnet-",
    "eni-",
    "10.0.1.23",
    "NSC_KEY",
    "NV_KEY",
    "nsc_key",
    "Environment",
)


@unittest.skipIf(cdk is None, "aws_cdk is not installed in this test environment")
class ComposeRunnerExecutionOutputTest(unittest.TestCase):
    """The execution output and failure cause explain the run without infrastructure.

    Each test follows a path through the synthesized definition as Step
    Functions would, running compose_runner's summary handler where the state
    machine invokes the summary Lambda.
    """

    @classmethod
    def setUpClass(cls) -> None:
        app = cdk.App(context={"composeRunnerVersion": "0.7.8"})
        repositories = ComposeRunnerImageRepositoriesStack(
            app,
            "ComposeRunnerImageRepositoriesStack",
            env=cdk.Environment(account=ACCOUNT_ID, region="us-east-1"),
        )
        stack = ComposeRunnerStack(
            app,
            "ComposeRunnerStack",
            ecs_image_repository=repositories.ecs_image_repository,
            lambda_image_repository=repositories.lambda_image_repository,
            env=cdk.Environment(account=ACCOUNT_ID, region="us-east-1"),
        )
        template = Template.from_stack(stack).to_json()
        cls.states = _state_machine_definition(template)["States"]
        cls.template_json = json.dumps(template)

    def _after_cost_check(self) -> dict:
        cost_check = self.states["CheckMonthlyCost"]
        self.assertEqual(cost_check["Next"], "EnforceMonthlyCostLimit")
        return _apply_result_path(
            dict(EXECUTION_INPUT),
            cost_check["ResultPath"],
            {"Payload": {"status": "OK", "allowed": True}, "StatusCode": 200},
        )

    def _invoke_summary(self, state_name: str, state_input: dict) -> dict:
        state = self.states[state_name]
        self.assertIn("run_summary.handler", self.template_json)
        payload = _apply_parameters(state["Parameters"], state_input)
        result = run_summary.handler(json.loads(json.dumps(payload)), None)
        return _apply_result_path(state_input, state.get("ResultPath", "$"), result)

    def success_output(self, task_state: str, ecs_result: dict) -> dict:
        task = self.states[task_state]
        state = _apply_result_path(self._after_cost_check(), task["ResultPath"], ecs_result)
        self.assertEqual(task["Next"], "SummarizeRun")
        self.assertTrue(self.states["SummarizeRun"].get("End"))
        return self._invoke_summary("SummarizeRun", state)

    def failure_cause(self, state_name: str, state: dict, error: dict) -> tuple:
        """Follow a caught failure to the Fail state: its (Error, Cause)."""
        catcher = self.states[state_name]["Catch"][0]
        self.assertEqual(catcher["ErrorEquals"], ["States.ALL"])
        self.assertEqual(catcher["Next"], "SummarizeFailure")
        state = _apply_result_path(state, catcher["ResultPath"], error)
        state = self._invoke_summary("SummarizeFailure", state)
        fail = self.states[self.states["SummarizeFailure"]["Next"]]
        self.assertEqual(fail["Type"], "Fail")
        self.assertEqual(fail["CausePath"], "States.JsonToString($.summary)")
        return fail["Error"], json.dumps(state["summary"], separators=(",", ":"))

    def test_successful_run_output(self) -> None:
        expected = {
            "artifact_prefix": EXECUTION_INPUT["artifact_prefix"],
            "meta_analysis_id": EXECUTION_INPUT["meta_analysis_id"],
            "environment": "production",
            "task_size": "standard",
            "ecs": {
                "StopCode": "EssentialContainerExited",
                "StoppedReason": "Essential container in task exited",
                "Containers": [{"Name": "ComposeRunnerContainer", "ExitCode": 0}],
            },
        }
        for task_state in ("RunFargateJob", "RunFargateJobLarge"):
            with self.subTest(task_state=task_state):
                output = self.success_output(task_state, _ecs_task(0))
                self.assertEqual(output, expected)
                for needle in FORBIDDEN:
                    self.assertNotIn(needle, json.dumps(output))

    def test_oom_killed_run_cause(self) -> None:
        ecs_failure = {
            "Error": "States.TaskFailed",
            "Cause": json.dumps(_ecs_task(137, OOM_REASON)),
        }
        for task_state in ("RunFargateJob", "RunFargateJobLarge"):
            with self.subTest(task_state=task_state):
                error, cause = self.failure_cause(
                    task_state, self._after_cost_check(), ecs_failure
                )
                self.assertEqual(error, "ComposeRunnerFailed")
                summary = json.loads(cause)
                self.assertEqual(summary["Error"], "States.TaskFailed")
                self.assertEqual(
                    summary["ecs"]["Containers"],
                    [{"Name": "ComposeRunnerContainer", "ExitCode": 137, "Reason": OOM_REASON}],
                )
                self.assertIn(OOM_REASON, summary["Cause"])
                self.assertEqual(summary["meta_analysis_id"], "pFGy6g3LRo9x")
                for needle in FORBIDDEN:
                    self.assertNotIn(needle, cause)

    def test_cost_check_failure_cause(self) -> None:
        lambda_failure = {
            "Error": "Lambda.Unknown",
            "Cause": json.dumps(
                {
                    "errorType": "RuntimeError",
                    "errorMessage": "COST_LIMIT_USD environment variable must be set.",
                }
            ),
        }
        error, cause = self.failure_cause("CheckMonthlyCost", dict(EXECUTION_INPUT), lambda_failure)
        self.assertEqual(error, "ComposeRunnerFailed")
        self.assertEqual(
            json.loads(cause)["Cause"],
            "RuntimeError: COST_LIMIT_USD environment variable must be set.",
        )

    def test_summary_failures_have_safe_fallbacks(self) -> None:
        run_catch = self.states["SummarizeRun"]["Catch"][0]
        self.assertEqual(run_catch["ErrorEquals"], ["States.ALL"])
        fallback = self.states[run_catch["Next"]]
        self.assertEqual(fallback["Type"], "Pass")
        self.assertTrue(fallback.get("End"))
        self.assertEqual(
            _apply_parameters(fallback["Parameters"], {**EXECUTION_INPUT, "ecs": _ecs_task(0)}),
            {
                "artifact_prefix": EXECUTION_INPUT["artifact_prefix"],
                "meta_analysis_id": EXECUTION_INPUT["meta_analysis_id"],
                "environment": "production",
                "task_size": "standard",
            },
        )

        failure_catch = self.states["SummarizeFailure"]["Catch"][0]
        unsummarized = self.states[failure_catch["Next"]]
        self.assertEqual(unsummarized["Type"], "Fail")
        self.assertEqual(unsummarized["Error"], "ComposeRunnerFailed")
        self.assertTrue(unsummarized["Cause"])

    def test_cost_check_outcomes(self) -> None:
        choice = self.states["EnforceMonthlyCostLimit"]

        def next_state(payload: dict) -> str:
            for rule in choice["Choices"]:
                variable = rule["Variable"]
                self.assertTrue(variable.startswith("$.cost_check.Payload."))
                value = payload.get(variable.rsplit(".", 1)[1])
                if "StringEquals" in rule and value == rule["StringEquals"]:
                    return rule["Next"]
                if "BooleanEquals" in rule and value is rule["BooleanEquals"]:
                    return rule["Next"]
            return choice["Default"]

        # The cost check returns status ERROR when Cost Explorer cannot be read.
        unreadable = next_state({"status": "ERROR", "allowed": False})
        self.assertEqual(unreadable, "CostCheckFailed")
        self.assertEqual(
            self.states[unreadable]["Cause"],
            "The monthly spend check could not be completed.",
        )
        self.assertEqual(next_state({"status": "OK", "allowed": False}), "CostLimitExceeded")
        self.assertEqual(next_state({"status": "OK", "allowed": True}), "SelectFargateTask")

    def test_fail_states_take_no_raw_error_or_cause(self) -> None:
        for name, state in self.states.items():
            if state["Type"] != "Fail":
                continue
            with self.subTest(fail_state=name):
                self.assertNotIn("ErrorPath", state)
                if "CausePath" in state:
                    self.assertEqual(state["CausePath"], "States.JsonToString($.summary)")
                else:
                    self.assertTrue(state["Cause"])

if __name__ == "__main__":
    unittest.main()
