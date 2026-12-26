import pytest

from src.common.config import PROJECT_ROOT, layer_path, load_config, require_env


def test_layer_path_is_under_project_root():
    assert layer_path(load_config(), "bronze") == PROJECT_ROOT / "data" / "bronze"

def test_require_env_fails_when_missing(monkeypatch):
    monkeypatch.delenv("NOT_A_REAL_SETTING", raising= False)
    with pytest.raises(RuntimeError, match = "NOT_A_REAL_SETTING"):
        require_env("NOT_A_REAL_SETTING")