from app.registry import TOOLS


def test_registry_contains_exact_first_version_tools():
    assert list(TOOLS) == [
        "task.create",
        "task.list",
        "task.status",
        "task.cancel",
        "task.recurring.create",
        "task.recurring.pause",
        "task.recurring.resume",
        "task.recurring.cancel",
        "task.dependency.create",
        "task.dependency.list",
    ]


def test_tool_specs_have_schemas_and_handlers():
    for spec in TOOLS.values():
        assert spec.name
        assert spec.description
        assert spec.input_schema["type"] == "object"
        assert callable(spec.handler)
