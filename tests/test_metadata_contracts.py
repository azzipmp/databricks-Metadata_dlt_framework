import json
from pathlib import Path

import pytest

from testing.metadata_test_runner import MetadataTestRunner


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = PROJECT_ROOT / "config"
TEST_CASES_PATH = Path(__file__).with_name("metadata_test_cases.json")

with TEST_CASES_PATH.open(encoding="utf-8") as file:
    TEST_CASES = json.load(file)["tests"]


@pytest.mark.parametrize(
    "test_case",
    TEST_CASES,
    ids=[test_case["id"] for test_case in TEST_CASES],
)
def test_metadata_contract(test_case):
    runner = MetadataTestRunner(CONFIG_DIR)
    violations = runner.run_case(test_case)
    assert not violations, "\n".join(violations)


def test_unknown_check_type_fails_explicitly():
    runner = MetadataTestRunner(CONFIG_DIR)
    with pytest.raises(ValueError, match="Unsupported metadata test check"):
        runner.run_case({"check": "not_a_real_check"})


def test_missing_metadata_file_fails_explicitly():
    runner = MetadataTestRunner(CONFIG_DIR)
    with pytest.raises(FileNotFoundError, match="Metadata configuration not found"):
        runner.run_case({
            "check": "unique_values",
            "config": "metadata/not_present.json",
            "list_key": "rules",
            "key": "rule_id",
        })
