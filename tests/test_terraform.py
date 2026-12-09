from __future__ import annotations

from pathlib import Path


def test_s3_and_kinesis_default_off(project_root: Path) -> None:
    variables = (project_root / "terraform" / "variables.tf").read_text(encoding="utf-8")
    example = (project_root / "terraform" / "terraform.tfvars.example").read_text(encoding="utf-8")
    for flag in ("enable_s3", "enable_kinesis", "enable_msf"):
        assert flag in variables
        assert f"{flag}" in example
        assert "false" in example
    assert 'default     = false' in variables
    assert "count  = var.enable_s3 ? 1 : 0" in (project_root / "terraform" / "main.tf").read_text(encoding="utf-8")
    kinesis = (project_root / "terraform" / "kinesis.tf").read_text(encoding="utf-8")
    assert "count            = var.enable_kinesis ? 1 : 0" in kinesis
    assert "kinesisanalytics.amazonaws.com" in (project_root / "terraform" / "main.tf").read_text(encoding="utf-8")


def test_gitignore_keeps_secrets_out(project_root: Path) -> None:
    ignore = (project_root / ".gitignore").read_text(encoding="utf-8")
    for name in (".env", "terraform.tfvars", "*.pem", "*.key"):
        assert name in ignore
