# noqa: flake8
import time
import logging
from configparser import ConfigParser

from .constants import INTEMEDIATE, OUTPUT
from .loggers import get_logger

main_logger = get_logger("Main")
worker_logger = get_logger("Worker")
driver_logger = get_logger("Driver")

def local_port(port) -> str:
    return f"127.0.0.1:{port}"


def init_folders():
    for folder in [INTEMEDIATE, OUTPUT]:
        folder.mkdir(exist_ok=True)


def wait(seconds: int = 1):
    logging.debug(f"WAITING {seconds} SECONDS")
    time.sleep(seconds)


def check_config(config: ConfigParser) -> ConfigParser:
    main_logger.info("CHECKING CONFIG")
    for item, option in [
        ("Manager", "noOfReducers"),
        ("Manager", "noOfMappers"),
    ]:
        assert config.has_option(item, option)

    for option in ("port", "timeout"):
        for item in ["Driver"] + [f"Worker{ix}" for ix in range(1, len(config.items()) - 2)]:
            assert config.has_option(item, option), f"MISSING {option} for {item}"
    main_logger.info("CONFIG IS PROPER")
    return config


def parse_configs():
    config = ConfigParser()
    config.optionxform = str
    config.read('config.ini')
    return check_config(config)


def get_workerPorts(config: ConfigParser) -> str:
    return ",".join([
        config[cc]["port"] for cc, _ in config.items() if cc.startswith("Worker")
    ])
