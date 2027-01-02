from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import jinja2
import pytest
import yaml
from kedro.pipeline import GroupedNodes
from slugify import slugify

from kedro_airflow.plugin import commands


@pytest.mark.parametrize(
    "pipeline_name,command,expected_airflow_dag",
    [
        # Test normal execution
        (
            "__default__",
            ["airflow", "create"],
            'tasks["node0"] >> tasks["node1"]',
        ),
        # Test execution with alternate pipeline name
        (
            "ds",
            ["airflow", "create", "--pipelines", "ds"],
            'tasks["node0"] >> tasks["node1"]',
        ),
        # Test with grouping
        # All the datasets are MemoryDataset(), so we have only one joined node without dependencies
        (
            "__default__",
            ["airflow", "create", "--group-by", "memory"],
            '@task(task_id="node0-node1-node2-node3-node4")',
        ),
        # As the example pipeline is not namespaced, each node is treated as a separate task.
        (
            "__default__",
            ["airflow", "create", "--group-by", "namespace"],
            '@task(task_id="node0")',
        ),
    ],
)
def test_create_airflow_dag(
    pipeline_name, command, expected_airflow_dag, cli_runner, metadata
):
    """Check the generation and validity of a simple Airflow DAG."""
    dag_name = "fake_project"
    dag_file = (
        metadata.project_path
        / "airflow_dags"
        / (
            f"{dag_name}_dag.py"
            if pipeline_name == "__default__"
            else f"{dag_name}_{pipeline_name}_dag.py"
        )
    )
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()

    with dag_file.open(encoding="utf-8") as f:
        dag_code = [line.strip() for line in f.read().splitlines()]

    assert expected_airflow_dag in dag_code
    dag_file.unlink()


def _create_kedro_airflow_yml(file_name: Path, content: dict[str, Any]):
    file_name.parent.mkdir(parents=True, exist_ok=True)
    with file_name.open("w") as fp:
        yaml.dump(content, fp)


def test_airflow_config_params(cli_runner, metadata):
    """Check if config variables are picked up"""
    dag_name = "fake_project"
    template_name = "airflow_params.j2"
    content = "{{ owner | default('hello')}}"

    _create_kedro_airflow_jinja_template(Path.cwd(), template_name, content)

    # default
    default_content = "hello"
    command = ["airflow", "create", "-j", template_name]
    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == default_content
    dag_file.unlink()


def test_airflow_config_params_cli(cli_runner, metadata):
    """Check if config variables are picked up"""
    dag_name = "fake_project"
    template_name = "airflow_params.j2"
    content = "{{ owner | default('hello')}}"

    _create_kedro_airflow_jinja_template(Path.cwd(), template_name, content)

    # "--params"
    expected_content = "testme"
    command = ["airflow", "create", "--params", "owner=testme", "-j", template_name]
    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == expected_content
    dag_file.unlink()


def test_airflow_config_params_from_config(cli_runner, metadata):
    """Check if config variables are picked up"""
    dag_name = "fake_project"
    template_name = "airflow_params.j2"
    content = "{{ owner | default('hello')}}"

    _create_kedro_airflow_jinja_template(Path.cwd(), template_name, content)

    # airflow.yml
    expected_content = "someone else"
    file_name = Path.cwd() / "conf" / "base" / "airflow.yml"
    _create_kedro_airflow_yml(file_name, {"default": {"owner": expected_content}})
    command = ["airflow", "create", "-j", template_name]
    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == expected_content
    file_name.unlink()
    dag_file.unlink()

    # ../airflow.yml
    expected_content = "yet someone else"
    file_name = Path.cwd() / "conf" / "base" / "airflow" / "default.yml"
    _create_kedro_airflow_yml(file_name, {"default": {"owner": expected_content}})
    command = ["airflow", "create", "-j", template_name]
    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == expected_content
    file_name.unlink()


def test_airflow_config_params_from_config_non_default(cli_runner, metadata):
    """Check if config variables are picked up"""
    dag_name = "fake_project"
    template_name = "airflow_params.j2"
    content = "{{ owner | default('hello')}}"
    default_content = "hello"

    _create_kedro_airflow_jinja_template(Path.cwd(), template_name, content)

    # random.yml
    expected_content = "yet someone else again"
    file_name = Path.cwd() / "conf" / "base" / "random.yml"
    _create_kedro_airflow_yml(file_name, {"default": {"owner": expected_content}})
    command = ["airflow", "create", "-j", template_name]
    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == default_content
    dag_file.unlink()

    # scheduler.yml
    file_name = Path.cwd() / "conf" / "base" / "scheduler.yml"
    _create_kedro_airflow_yml(file_name, {"default": {"owner": expected_content}})
    command = ["airflow", "create", "-j", template_name]
    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)
    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == expected_content
    dag_file.unlink()
    file_name.unlink()


def test_airflow_config_params_env(cli_runner, metadata):
    """Check if config variables are picked up"""
    dag_name = "fake_project"
    template_name = "airflow_params.j2"
    content = "{{ owner | default('hello')}}"

    _create_kedro_airflow_jinja_template(Path.cwd(), template_name, content)

    # env
    expected_content = "again someone else"
    file_name = Path.cwd() / "conf" / "local" / "airflow.yml"
    _create_kedro_airflow_yml(file_name, {"default": {"owner": expected_content}})
    command = ["airflow", "create", "-j", template_name, "-e", "local"]
    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == expected_content
    file_name.unlink()
    dag_file.unlink()


def test_airflow_config_params_custom_pipeline(cli_runner, metadata):
    """Check if config variables are picked up"""
    dag_name = "fake_project"
    template_name = "airflow_params.j2"
    content = "{{ owner | default('hello')}}"

    _create_kedro_airflow_jinja_template(Path.cwd(), template_name, content)

    # custom pipeline name
    expected_content = "finally someone else"
    file_name = Path.cwd() / "conf" / "base" / "airflow.yml"
    _create_kedro_airflow_yml(
        file_name, {"default": {"owner": "foobar"}, "ds": {"owner": expected_content}}
    )
    command = ["airflow", "create", "-j", template_name, "-p", "ds"]
    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_ds_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == expected_content
    dag_file.unlink()


def _create_kedro_airflow_jinja_template(path: Path, name: str, content: str):
    (path / name).write_text(content)


def test_custom_template_exists(cli_runner, metadata):
    """Test execution with different dir and filename for Jinja2 Template"""
    dag_name = "fake_project"
    template_name = "custom_template.j2"
    command = ["airflow", "create", "-j", template_name]
    content = "print('my custom dag')"
    # because there are no jinja variables
    expected_content = content

    _create_kedro_airflow_jinja_template(Path.cwd(), template_name, content)

    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()
    assert dag_file.read_text() == expected_content


def test_custom_template_nonexistent(cli_runner, metadata):
    """Test execution with different dir and filename for Jinja2 Template"""
    template_name = "non_existent_custom_template.j2"
    command = ["airflow", "create", "-j", template_name]
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 2
    assert (
        f"Error: Invalid value for '-j' / '--jinja-file': File '{template_name}' does not exist."
        in result.stderr
    )


def _kedro_create_env(project_root: Path, env: str):
    (project_root / "conf" / env).mkdir(parents=True)


def _kedro_remove_env(project_root: Path, env: str):
    shutil.rmtree(project_root / "conf" / env)


def test_create_airflow_dag_env_parameter_exists(cli_runner, metadata):
    """Test the `env` parameter"""
    dag_name = "fake_project"
    command = ["airflow", "create", "--env", "remote"]

    _kedro_create_env(Path.cwd(), "remote")

    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_remote_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()

    expected_airflow_dag = 'tasks["node0"] >> tasks["node1"]'
    with dag_file.open(encoding="utf-8") as f:
        dag_code = [line.strip() for line in f.read().splitlines()]
    assert expected_airflow_dag in dag_code

    _kedro_remove_env(Path.cwd(), "remote")


@pytest.mark.parametrize(
    "tags, expected_airflow_dags, unexpected_airflow_dags",
    [
        # Test one tag
        (
            ["--tags", "tag0"],
            ['tasks["node0"] >> tasks["node2"]'],
            ['tasks["node0"] >> tasks["node1"]'],
        ),
        # Test few tags with whitespaces
        (
            ["--tags", "tag0 , tag1"],
            ['tasks["node0"] >> tasks["node2"]', 'tasks["node0"] >> tasks["node3"]'],
            ['tasks["node0"] >> tasks["node1"]', 'tasks["node0"] >> tasks["node4"]'],
        ),
    ],
)
def test_create_airflow_dag_tags_parameter_exists(
    tags, expected_airflow_dags, unexpected_airflow_dags, cli_runner, metadata
):
    """Test the `tags` parameter"""
    dag_name = "fake_project"
    command = ["airflow", "create", "--env", "remote"] + tags

    _kedro_create_env(Path.cwd(), "remote")

    dag_file = Path.cwd() / "airflow_dags" / f"{dag_name}_remote_dag.py"
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)
    assert dag_file.exists()

    with dag_file.open(encoding="utf-8") as f:
        dag_code = [line.strip() for line in f.read().splitlines()]
    for expected_dag in expected_airflow_dags:
        assert expected_dag in dag_code
    for unexpected_dag in unexpected_airflow_dags:
        assert unexpected_dag not in dag_code

    _kedro_remove_env(Path.cwd(), "remote")


def test_create_airflow_dag_nonexistent_pipeline(cli_runner, metadata):
    """Test executing with a non-existing pipeline"""
    command = ["airflow", "create", "--pipelines", "de"]
    result = cli_runner.invoke(commands, command, obj=metadata)
    assert result.exit_code == 1
    assert (
        "kedro.framework.cli.utils.KedroCliError: Pipeline de not found."
        in result.stdout
    )


def test_create_airflow_all_dags(cli_runner, metadata):
    command = ["airflow", "create", "--all"]
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)

    for dag_name, pipeline_name in [
        ("fake_project", "__default__"),
        ("fake_project", "ds"),
    ]:
        dag_file = (
            metadata.project_path
            / "airflow_dags"
            / (
                f"{dag_name}_dag.py"
                if pipeline_name == "__default__"
                else f"{dag_name}_{pipeline_name}_dag.py"
            )
        )
        assert dag_file.exists()

        expected_airflow_dag = 'tasks["node0"] >> tasks["node1"]'
        with dag_file.open(encoding="utf-8") as f:
            dag_code = [line.strip() for line in f.read().splitlines()]
        assert expected_airflow_dag in dag_code
        dag_file.unlink()


def test_create_airflow_comma_separated_pipelines(cli_runner, metadata):
    """Test that --pipelines accepts a comma-separated list."""
    command = ["airflow", "create", "--pipelines", "__default__,ds"]
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)

    for dag_name, pipeline_name in [
        ("fake_project", "__default__"),
        ("fake_project", "ds"),
    ]:
        dag_file = (
            metadata.project_path
            / "airflow_dags"
            / (
                f"{dag_name}_dag.py"
                if pipeline_name == "__default__"
                else f"{dag_name}_{pipeline_name}_dag.py"
            )
        )
        assert dag_file.exists()
        dag_file.unlink()


def test_create_airflow_all_and_pipeline(cli_runner, metadata):
    command = ["airflow", "create", "--all", "-p", "ds"]
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 2
    assert (
        "Error: Invalid value: The `--all` and `--pipelines` option are mutually exclusive."
        in result.stderr
    )


def test_create_airflow_conf_source(cli_runner, metadata):
    command = ["airflow", "create", "--conf-source", "conf"]
    result = cli_runner.invoke(commands, command, obj=metadata)
    assert result.exit_code == 0
    dag_file = metadata.project_path / "airflow_dags" / "fake_project_dag.py"

    assert dag_file.exists()

    expected_airflow_dag = 'conf_source = "conf" or Path.cwd() / "conf"'
    with dag_file.open(encoding="utf-8") as f:
        dag_code = [line.strip() for line in f.read().splitlines()]
        assert expected_airflow_dag in dag_code
    dag_file.unlink()


@pytest.mark.parametrize("value", ["memory", "MEMORY", "namespace", "NaMeSpAcE"])
def test_group_by_valid_commands(cli_runner, metadata, value):
    command = ["airflow", "create", "--group-by", value]
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0


def test_group_by_invalid_value(cli_runner, metadata):
    command = ["airflow", "create", "--group-by", "asdasdasd"]
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 2
    assert (
        "Error: Invalid value for '-g' / '--group-by': 'asdasdasd' is not one of 'memory', 'namespace'."
        in result.stderr
    )


def test_namespace_groupby_on_non_namespaced_pipeline(cli_runner, metadata):
    """Check --group-by namespace on a non-namespaced pipeline produces per-node tasks via node_names."""
    command = ["airflow", "create", "--group-by", "namespace"]
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)

    dag_file = metadata.project_path / "airflow_dags" / "fake_project_dag.py"
    assert dag_file.exists()

    dag_content = dag_file.read_text()

    # Verify TaskFlow @task decorator is used
    assert "@task(" in dag_content
    assert "task_id=" in dag_content

    # With non-namespaced test pipeline, --group-by namespace produces type="nodes" groups,
    # so each node becomes an individual task using node_names
    assert "_run_kedro_node(node_names=[" in dag_content

    dag_file.unlink()


def test_memory_grouping_uses_node_names_parameter(cli_runner, metadata):
    """Check that memory grouping uses node_names parameter."""
    command = ["airflow", "create", "--group-by", "memory"]
    result = cli_runner.invoke(commands, command, obj=metadata)

    assert result.exit_code == 0, (result.exit_code, result.stdout)

    dag_file = metadata.project_path / "airflow_dags" / "fake_project_dag.py"
    assert dag_file.exists()

    dag_content = dag_file.read_text()

    # Verify memory grouping renders a static node_names list via TaskFlow @task
    assert "_run_kedro_node(node_names=[" in dag_content
    assert "@task(" in dag_content

    dag_file.unlink()


def _load_template() -> jinja2.Template:
    """Load the default DAG template with the same Jinja2 environment as the plugin."""
    jinja_file = (
        Path(__file__).parent.parent / "kedro_airflow" / "airflow_dag_template.j2"
    )
    loader = jinja2.FileSystemLoader(jinja_file.parent)
    jinja_env = jinja2.Environment(autoescape=True, loader=loader, lstrip_blocks=True)
    jinja_env.filters["slugify"] = slugify
    return jinja_env.get_template(jinja_file.name)


def test_generated_dag_uses_airflow_sdk_imports(cli_runner, metadata):
    """Generated DAG must import from airflow.sdk (Airflow 3.x API, incompatible with 2.x)."""
    command = ["airflow", "create"]
    result = cli_runner.invoke(commands, command, obj=metadata)
    assert result.exit_code == 0, (result.exit_code, result.stdout)

    dag_file = metadata.project_path / "airflow_dags" / "fake_project_dag.py"
    dag_content = dag_file.read_text()

    assert "from airflow.sdk import dag, task" in dag_content
    assert "def _run_kedro_node(" in dag_content
    dag_file.unlink()


def test_schedule_interval_config_maps_to_schedule(cli_runner, metadata):
    """schedule_interval in airflow.yml is passed through to the schedule= template variable."""
    file_name = metadata.project_path / "conf" / "base" / "airflow.yml"
    _create_kedro_airflow_yml(file_name, {"default": {"schedule_interval": "@daily"}})

    command = ["airflow", "create"]
    result = cli_runner.invoke(commands, command, obj=metadata)
    assert result.exit_code == 0, (result.exit_code, result.stdout)

    dag_file = metadata.project_path / "airflow_dags" / "fake_project_dag.py"
    dag_content = dag_file.read_text()

    assert 'schedule="@daily"' in dag_content
    file_name.unlink()
    dag_file.unlink()


def test_namespace_grouping_renders_namespaces_call():
    """Check that namespace-typed GroupedNodes render session.run with namespaces= parameter."""
    node_objs = [
        GroupedNodes(
            name="data_engineering",
            type="namespace",
            nodes=["ingest_data", "clean_data"],
            dependencies=[],
        ),
        GroupedNodes(
            name="data_science",
            type="namespace",
            nodes=["train_model"],
            dependencies=["data_engineering"],
        ),
    ]
    dag_content = _load_template().render(
        dag_name="my_project",
        node_objs=node_objs,
        env="local",
        pipeline_name="__default__",
        package_name="my_project",
        conf_source="",
    )

    # Namespace groups call _run_kedro_node with namespaces=, not node_names=
    assert '_run_kedro_node(namespaces=["data_engineering"])' in dag_content
    assert '_run_kedro_node(namespaces=["data_science"])' in dag_content
    assert "_run_kedro_node(node_names=[" not in dag_content
    # Dependency wiring is preserved
    assert 'tasks["data-engineering"] >> tasks["data-science"]' in dag_content


def test_mixed_grouping_renders_both_branches():
    """Template correctly renders both namespace and nodes branches in the same DAG."""
    node_objs = [
        GroupedNodes(
            name="data_engineering",
            type="namespace",
            nodes=["ingest_data", "clean_data"],
            dependencies=[],
        ),
        GroupedNodes(
            name="split_train_evaluate",
            type="nodes",
            nodes=["split_data", "train_model", "evaluate_model"],
            dependencies=["data_engineering"],
        ),
    ]
    dag_content = _load_template().render(
        dag_name="my_project",
        node_objs=node_objs,
        env="local",
        pipeline_name="__default__",
        package_name="my_project",
        conf_source="",
    )

    # Namespace group uses namespaces=
    assert '_run_kedro_node(namespaces=["data_engineering"])' in dag_content
    # Nodes group uses node_names=
    assert (
        '_run_kedro_node(node_names=["split_data", "train_model", "evaluate_model"])'
        in dag_content
    )
    # Dependency wiring between the two group types
    assert 'tasks["data-engineering"] >> tasks["split-train-evaluate"]' in dag_content


def test_create_airflow_dags_have_unique_dag_ids(cli_runner, metadata):
    """Check that DAGs of different pipelines and environments do not share a `dag_id`."""
    dags_folder = metadata.project_path / "airflow_dags"
    expected_dag_ids = {
        "fake_project_dag.py": "fake-project",
        "fake_project_ds_dag.py": "fake-project-ds",
        "fake_project_base_dag.py": "fake-project-base",
        "fake_project_base_ds_dag.py": "fake-project-base-ds",
    }

    for command in (
        ["airflow", "create", "--all"],
        ["airflow", "create", "--all", "--env", "base"],
    ):
        result = cli_runner.invoke(commands, command, obj=metadata)
        assert result.exit_code == 0, (result.exit_code, result.stdout)

    for file_name, dag_id in expected_dag_ids.items():
        dag_file = dags_folder / file_name
        assert f'dag_id="{dag_id}",' in dag_file.read_text(encoding="utf-8")
        dag_file.unlink()
