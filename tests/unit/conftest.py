import pytest

from pathlib import Path


@pytest.fixture
def text_path():
    return Path(__file__).parent.joinpath(
        "artefacts",
        "sample_text.txt",
    ).with_suffix(".txt")