"""Run metadata-driven validation cases against ETL configuration files."""

import json
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List


class MetadataTestRunner:
    """Validate metadata contracts using test cases declared in JSON."""

    SUPPORTED_TRANSFORMATIONS = {
        "trim",
        "uppercase",
        "lowercase",
        "cast",
        "remove_duplicates",
        "add_audit_columns",
        "add_calculated_column",
        "add_date_columns",
    }

    def __init__(self, config_dir: Path):
        self.config_dir = Path(config_dir)

    def _load_json(self, relative_path: str) -> Dict[str, Any]:
        path = self.config_dir / relative_path
        try:
            with path.open(encoding="utf-8") as file:
                return json.load(file)
        except FileNotFoundError as error:
            raise FileNotFoundError(f"Metadata configuration not found: {path}") from error
        except json.JSONDecodeError as error:
            raise ValueError(f"Invalid JSON in {path}: {error}") from error

    def _entries(self, config_path: str, list_key: str) -> List[Dict[str, Any]]:
        config = self._load_json(config_path)
        entries: Any = config
        for key in list_key.split("."):
            if not isinstance(entries, dict):
                entries = None
                break
            entries = entries.get(key)
        if not isinstance(entries, list):
            raise ValueError(f"{config_path}: expected '{list_key}' to be a list")
        return entries

    def run_case(self, test_case: Dict[str, Any]) -> List[str]:
        """Run one declarative test case and return any contract violations."""
        check = test_case.get("check")
        handlers = {
            "table_contracts": self._check_table_contracts,
            "unique_values": self._check_unique_values,
            "dq_rule_columns": self._check_dq_rule_columns,
            "transformation_links": self._check_transformation_links,
            "supported_transformations": self._check_supported_transformations,
        }
        handler = handlers.get(check)
        if handler is None:
            raise ValueError(f"Unsupported metadata test check: {check!r}")
        return handler(test_case)

    def _check_table_contracts(self, test_case: Dict[str, Any]) -> List[str]:
        tables = self._entries(test_case["config"], test_case.get("list_key", "tables"))
        required_fields = test_case["required_fields"]
        allowed_partition_columns = set()
        metadata_config_path = test_case.get("metadata_config")
        if metadata_config_path:
            pipeline_config = self._load_json(metadata_config_path)
            allowed_partition_columns = set(
                pipeline_config.get("layers", {})
                .get("bronze", {})
                .get("metadata_columns", {})
            )
        errors = []

        for table in tables:
            if test_case.get("enabled_only", True) and not table.get("enabled", True):
                continue
            name = table.get("source_name", "<unnamed>")
            missing = [field for field in required_fields if field not in table]
            if missing:
                errors.append(f"{name}: missing required fields {missing}")
                continue

            schema = table.get("schema", {})
            for field in table.get("primary_key", []):
                if field not in schema:
                    errors.append(f"{name}: primary key '{field}' is absent from schema")
            for field in table.get("partition_columns", []):
                if field not in schema and field not in allowed_partition_columns:
                    errors.append(f"{name}: partition column '{field}' is absent from schema")

        if not tables:
            errors.append(f"{test_case['config']}: no table metadata found")
        return errors

    def _check_unique_values(self, test_case: Dict[str, Any]) -> List[str]:
        entries = self._entries(test_case["config"], test_case["list_key"])
        key = test_case["key"]
        counts = Counter(entry.get(key) for entry in entries)
        duplicates = sorted(value for value, count in counts.items() if count > 1)
        return [f"{key} values must be unique; duplicates: {duplicates}"] if duplicates else []

    def _check_dq_rule_columns(self, test_case: Dict[str, Any]) -> List[str]:
        tables = self._entries(test_case["table_config"], "tables")
        rules = self._entries(test_case["dq_config"], "dq_rules")
        rules_by_id: Dict[str, List[Dict[str, Any]]] = {}
        for rule in rules:
            rules_by_id.setdefault(rule.get("rule_id"), []).append(rule)

        errors = []
        for table in tables:
            if not table.get("enabled", True):
                continue
            table_name = table.get("source_name", "<unnamed>")
            schema = table.get("schema", {})
            for rule_id in table.get("dq_rules", []):
                matched_rules = rules_by_id.get(rule_id, [])
                if not matched_rules:
                    errors.append(f"{table_name}: DQ rule '{rule_id}' is not defined")
                    continue
                if len(matched_rules) > 1:
                    errors.append(f"{table_name}: DQ rule '{rule_id}' is defined more than once")
                    continue
                column = matched_rules[0].get("column")
                if column not in schema:
                    errors.append(
                        f"{table_name}: DQ rule '{rule_id}' references "
                        f"column '{column}' absent from its schema"
                    )
        return errors

    def _check_transformation_links(self, test_case: Dict[str, Any]) -> List[str]:
        tables = self._entries(test_case["table_config"], "tables")
        transformations = self._entries(
            test_case["transformation_config"],
            f"transformations.{test_case['layer']}",
        )
        table_field = test_case["table_field"]
        table_names = {
            table.get(table_field)
            for table in tables
            if table.get("enabled", True) and table.get(table_field)
        }
        errors = []

        for transformation in transformations:
            if not transformation.get("enabled", True):
                continue
            name = transformation.get("name", "<unnamed>")
            sources = transformation.get(test_case["source_field"], [])
            if isinstance(sources, str):
                sources = [sources]
            for source in sources:
                if source not in table_names:
                    errors.append(
                        f"{name}: source '{source}' does not match an enabled "
                        f"table {table_field}"
                    )
        return errors

    def _check_supported_transformations(self, test_case: Dict[str, Any]) -> List[str]:
        transformations = self._entries(
            test_case["config"],
            f"transformations.{test_case['layer']}",
        )
        errors = []

        def visit(items: Any, transformation_name: str) -> None:
            if isinstance(items, dict):
                transform_type = items.get("type")
                if transform_type and transform_type not in self.SUPPORTED_TRANSFORMATIONS:
                    errors.append(
                        f"{transformation_name}: unsupported transformation '{transform_type}'"
                    )
                for value in items.values():
                    visit(value, transformation_name)
            elif isinstance(items, list):
                for item in items:
                    visit(item, transformation_name)

        for transformation in transformations:
            if transformation.get("enabled", True):
                visit(transformation, transformation.get("name", "<unnamed>"))
        return errors
