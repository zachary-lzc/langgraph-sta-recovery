from pathlib import Path

import pytest
from typer.testing import CliRunner

from langgraph_sta_recovery import cli as cli_module
from langgraph_sta_recovery.cli import app, ensure_resume_is_safe
from langgraph_sta_recovery.config import RuntimeSettings
from langgraph_sta_recovery.conversation.store import ConversationStore
from langgraph_sta_recovery.graph import build_graph
from langgraph_sta_recovery.runtime import open_sqlite_checkpointer


def settings_values(tmp_path: Path) -> dict[str, object]:
    return {
        "mysql_url": "mysql+pymysql://user:password@127.0.0.1:3306/storage",
        "lingxing_base_url": "http://127.0.0.1:8080",
        "pulsar_service_url": "pulsar://127.0.0.1:6650",
        "zhipu_api_key": "test-secret",
        "zhipu_base_url": "https://open.bigmodel.cn/api/paas/v4/",
        "zhipu_chat_model": "glm-4-flash",
        "checkpoint_db_path": tmp_path / "nested" / "checkpoints.sqlite",
    }


def test_sqlite_checkpointer_creates_parent_without_loading_env(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "checkpoints.sqlite"

    with open_sqlite_checkpointer(path) as saver:
        assert saver.conn.execute("SELECT 1").fetchone() == (1,)

    assert path.exists()


def test_approval_resume_requires_both_write_guards(tmp_path: Path) -> None:
    settings = RuntimeSettings(_env_file=None, **settings_values(tmp_path))

    with pytest.raises(ValueError, match="ALLOW_DATABASE_WRITES"):
        ensure_resume_is_safe(settings, action="approve", confirm_live_write=True)

    enabled = settings.model_copy(update={"allow_database_writes": True})
    with pytest.raises(ValueError, match="confirm-live-write"):
        ensure_resume_is_safe(enabled, action="approve", confirm_live_write=False)

    ensure_resume_is_safe(enabled, action="approve", confirm_live_write=True)


def test_non_approval_resume_does_not_require_database_write_guard(tmp_path: Path) -> None:
    settings = RuntimeSettings(_env_file=None, **settings_values(tmp_path))

    ensure_resume_is_safe(settings, action="check", confirm_live_write=False)
    ensure_resume_is_safe(settings, action="reject", confirm_live_write=False)


def test_live_write_thread_allowlist_is_trimmed_and_deduplicated(tmp_path: Path) -> None:
    settings = RuntimeSettings(
        _env_file=None,
        **settings_values(tmp_path),
        live_write_allowed_thread_ids=" EX-1,EX-2,EX-1 ",
    )

    assert settings.live_write_allowed_threads == frozenset({"EX-1", "EX-2"})


def test_manual_resume_requires_current_operator() -> None:
    with pytest.raises(ValueError, match="--resumed-by"):
        cli_module.ensure_manual_resume_has_operator(
            action="retry_after_correction",
            resumed_by=None,
        )
    with pytest.raises(ValueError, match="--resumed-by"):
        cli_module.ensure_manual_resume_has_operator(
            action="terminate",
            resumed_by="",
        )

    cli_module.ensure_manual_resume_has_operator(
        action="retry_after_correction",
        resumed_by="warehouse-reviewer",
    )
    cli_module.ensure_manual_resume_has_operator(action="check", resumed_by=None)


def test_cli_help_never_requires_dotenv() -> None:
    result = CliRunner().invoke(app, ["--help"])

    assert result.exit_code == 0
    assert "start" in result.stdout
    assert "resume" in result.stdout
    assert "inspect" in result.stdout
    assert "db-init" in result.stdout
    assert "demo" in result.stdout
    assert "serve" in result.stdout
    assert "reconcile-case-index" in result.stdout


def test_reconcile_cli_defaults_to_dry_run_and_apply_is_explicit(
    tmp_path: Path,
    monkeypatch,
    fakes,
    valid_input,
) -> None:
    settings = RuntimeSettings(
        _env_file=None,
        **settings_values(tmp_path),
        conversation_db_path=tmp_path / "conversations.sqlite",
    )
    with open_sqlite_checkpointer(settings.checkpoint_db_path) as checkpointer:
        graph = build_graph(services=fakes.services, checkpointer=checkpointer)
        graph.invoke(valid_input, config={"configurable": {"thread_id": "EX-1"}})
    monkeypatch.setattr(cli_module, "load_runtime_settings", lambda: settings)

    dry_run = CliRunner().invoke(app, ["reconcile-case-index", "--dry-run"])
    with ConversationStore(settings.conversation_db_path) as store:
        assert store.get_case("EX-1") is None

    applied = CliRunner().invoke(app, ["reconcile-case-index", "--apply"])
    with ConversationStore(settings.conversation_db_path) as store:
        assert store.get_case("EX-1") is not None

    assert dry_run.exit_code == 0
    assert '"mode": "dry-run"' in dry_run.stdout
    assert applied.exit_code == 0
    assert '"mode": "apply"' in applied.stdout


def test_demo_help_registers_long_running_console_without_dotenv() -> None:
    result = CliRunner().invoke(app, ["demo", "--help"])

    assert result.exit_code == 0
    assert "console" in result.stdout


def test_resume_cli_accepts_corrected_warehouse_operation_status_without_dotenv() -> None:
    result = CliRunner().invoke(app, ["resume", "--help"])

    assert result.exit_code == 0
    assert "Corrected warehouse" in result.stdout
    assert "--resumed-by" in result.stdout


def test_resume_cli_rejects_missing_checkpoint_before_external_resources(
    tmp_path: Path,
    monkeypatch,
) -> None:
    settings = RuntimeSettings(_env_file=None, **settings_values(tmp_path))
    monkeypatch.setattr(cli_module, "load_runtime_settings", lambda: settings)

    def fail_external_resources(_settings):
        raise AssertionError("external resources must not open for a missing checkpoint")

    monkeypatch.setattr(cli_module, "open_runtime_resources", fail_external_resources)

    result = CliRunner().invoke(
        app,
        [
            "resume",
            "--thread-id",
            "MISSING-THREAD",
            "--action",
            "retry_after_correction",
            "--resumed-by",
            "warehouse-reviewer",
        ],
    )

    assert result.exit_code != 0
    assert "No checkpoint found for thread_id=MISSING-THREAD" in result.output
    assert "external resources must not open" not in result.output


def test_cli_inspect_reads_simulated_checkpoint_without_dotenv(
    tmp_path: Path,
    fakes,
    valid_input,
) -> None:
    path = tmp_path / "checkpoints.sqlite"
    config = {"configurable": {"thread_id": valid_input["exception_id"]}}
    with open_sqlite_checkpointer(path) as saver:
        graph = build_graph(services=fakes.services, checkpointer=saver)
        graph.invoke(valid_input, config=config)

    result = CliRunner().invoke(
        app,
        [
            "inspect",
            "--thread-id",
            valid_input["exception_id"],
            "--checkpoint-db",
            str(path),
        ],
    )

    assert result.exit_code == 0
    assert '"workflow_stage": "approval"' in result.stdout
    assert '"exception_id": "EX-1"' in result.stdout
