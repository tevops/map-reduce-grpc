import pytest

from pathlib import Path
from configparser import ConfigParser

from counter.utils import constants


@pytest.fixture
def text_path():
    return Path(__file__).parent.joinpath(
        "artefacts",
        "sample_text.txt",
    ).with_suffix(".txt")

@pytest.fixture
def config_file_content():
    config = ConfigParser()
    config.optionxform = str
    config.read(
        constants.CONFIG
    )
    return config