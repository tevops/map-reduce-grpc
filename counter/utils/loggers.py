import json
import logging

from sys import argv
from logging import config
from counter.utils.constants import LOGGER


def load_logging_config():
    with open(LOGGER.as_posix(), "r") as path:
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
    config.dictConfig(CONFIG)

    logger = logging.getLogger(name)
    return logger
