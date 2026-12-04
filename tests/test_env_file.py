import pytest

from scripts.env_file import assignments


def test_dotenv_assignment_syntax_is_recognized() -> None:
    assert assignments(
        [
            '  CLIENT_TOKEN = "preserve-me" # comment',
            "MANAGER_TOKEN=''",
            "export HARNESS_TOKEN=abc",
        ]
    ) == {"CLIENT_TOKEN": "preserve-me", "MANAGER_TOKEN": "", "HARNESS_TOKEN": "abc"}
    with pytest.raises(ValueError):
        assignments(["CLIENT_TOKEN=one", " CLIENT_TOKEN = two"])
