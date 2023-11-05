# noqa: flake8
import time
import logging

import counter.utils.constants

from configparser import ConfigParser
from counter.utils.loggers import get_logger

main_logger = get_logger("Main")
worker_logger = get_logger("Worker")
driver_logger = get_logger("Driver")

def local_port(port) -> str:
    return f"127.0.0.1:{port}"

def init_folders():
    for folder in [
        constants.INTEMEDIATE,
        constants.OUTPUT,
    ]:
        folder.mkdir(exist_ok=True)


def wait(seconds: int = constants.REFRESH_RATE):
    logging.debug(f"WAITING {seconds} SECONDS")
    time.sleep(seconds)

def check_config(config: ConfigParser) -> ConfigParser:
    main_logger.info("CHECKING CONFIG")

    for item, option in [
        ("Manager", "noOfReducers"),
        ("Manager", "noOfMappers"),
    ]:
        assert config.has_option(item, option)

    workers = [f"Worker{ix}" for ix in range(1, len(config.items()) - 3)]
    for option in ("port", "timeout"):
        for item in ["Driver"] + workers:
            assert config.has_option(item, option), f"MISSING {option} for {item}"

    worker_ports = get_workerPorts(config=config)
    assert len(
        set(worker_ports.split(","))
    )==len(
        worker_ports.split(",")
    ), "PORT COLLISION IN CONFIG"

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
