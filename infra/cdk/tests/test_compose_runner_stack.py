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
    """Step Functions ResultPath for the two forms this machine uses."""
    if result_path is None:
        return dict(state_input)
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

# A RUN_JOB result: the ECS task description, abridged.
ECS_RUN_JOB_RESULT = {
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

FORBIDDEN = (ACCOUNT_ID, BUCKET, "arn:aws", "subnet-", "eni-", "10.0.1.23", "NSC_KEY", "NV_KEY")


@unittest.skipIf(cdk is None, "aws_cdk is not installed in this test environment")
class ComposeRunnerExecutionOutputTest(unittest.TestCase):
    """The execution output and failure causes name no AWS infrastructure."""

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
        cls.states = _state_machine_definition(Template.from_stack(stack).to_json())["States"]

    def _sample_output(self, task_state: str) -> dict:
        """Follow the success path through the definition, as Step Functions would."""
        states = self.states
        state_input = dict(EXECUTION_INPUT)

        cost_check = states["CheckMonthlyCost"]
        state_input = _apply_result_path(
            state_input,
            cost_check["ResultPath"],
            {"Payload": {"status": "OK", "allowed": True}, "StatusCode": 200},
        )
        self.assertEqual(cost_check["Next"], "EnforceMonthlyCostLimit")

        task = states[task_state]
        state_input = _apply_result_path(state_input, task["ResultPath"], ECS_RUN_JOB_RESULT)
        self.assertEqual(task["Next"], "ComposeRunnerOutput")

        output_state = states["ComposeRunnerOutput"]
        self.assertTrue(output_state.get("End"))
        return _apply_parameters(output_state["Parameters"], state_input)

    def test_execution_output_carries_only_job_fields(self) -> None:
        expected = {
            "status": "SUCCEEDED",
            "artifact_prefix": EXECUTION_INPUT["artifact_prefix"],
            "meta_analysis_id": EXECUTION_INPUT["meta_analysis_id"],
        }
        for task_state in ("RunFargateJob", "RunFargateJobLarge"):
            with self.subTest(task_state=task_state):
                output = self._sample_output(task_state)
                self.assertEqual(output, expected)
                for needle in FORBIDDEN:
                    self.assertNotIn(needle, json.dumps(output))

    def test_ecs_task_result_is_discarded(self) -> None:
        for task_state in ("RunFargateJob", "RunFargateJobLarge"):
            with self.subTest(task_state=task_state):
                task = self.states[task_state]
                self.assertIn("ResultPath", task)
                self.assertIsNone(task["ResultPath"])
                self.assertNotIn("ResultSelector", task)

    def test_failures_end_in_fail_states_with_fixed_causes(self) -> None:
        expected_catch = {
            "RunFargateJob": "ComposeRunnerTaskFailed",
            "RunFargateJobLarge": "ComposeRunnerTaskFailed",
            "CheckMonthlyCost": "CostCheckFailed",
        }
        for state_name, fail_state in expected_catch.items():
            with self.subTest(state=state_name):
                catchers = self.states[state_name]["Catch"]
                self.assertEqual(len(catchers), 1)
                self.assertEqual(catchers[0]["ErrorEquals"], ["States.ALL"])
                self.assertEqual(catchers[0]["Next"], fail_state)

        for name, state in self.states.items():
            if state["Type"] != "Fail":
                continue
            with self.subTest(fail_state=name):
                self.assertNotIn("CausePath", state)
                self.assertNotIn("ErrorPath", state)
                self.assertTrue(state["Cause"])
                self.assertEqual(state["Error"], name)


if __name__ == "__main__":
    unittest.main()
