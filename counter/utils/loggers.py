import json
import logging

from logging.config import dictConfig
from pathlib import Path
from sys import argv
from typing import ClassVar

def load_logging_config():
    with open((
        Path(__file__)
                .parent
                .joinpath("configs", "logging_config")
                .with_suffix(".json")
            ),
            "r",
    ) as path:
        return json.load(path)


CONFIG = load_logging_config()

def get_level_from_cli():
    level = list(
        filter(
            lambda arg: "--llevel:" in arg,
            argv,
        )
    )
    return level[0].split(":")[-1] if len(level)==1 else "INFO"

def get_logger(name: str) -> logging.Logger:
    CONFIG["loggers"][name]["level"] = getattr(
        logging,
        get_level_from_cli(),
    )
    dictConfig(CONFIG)

    logger = logging.getLogger(name)
    return logger

class LoggedClass:

    def __init__(self, *args, **kwargs):
        self.logger = get_logger(self.__class__.__name__)
        self.logger.debug("-- init --")
