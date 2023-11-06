import time
import shutil
import logging
from copy import deepcopy
from typing import Dict, List
from configparser import ConfigParser

from counter.utils import constants
from counter.utils.loggers import get_logger

main_logger = get_logger(constants.MANAGER)
worker_logger = get_logger(constants.WORKER)
driver_logger = get_logger(constants.DRIVER)


def check_manager(_config: ConfigParser):
    for item, option in [
        (constants.MANAGER, constants.M),
        (constants.MANAGER, constants.N),
    ]:
        assert _config.has_option(item, option)
    main_logger.debug(f"{constants.MANAGER} block ok")
    return True

def check_driver(_config: ConfigParser):

    for option in [constants.PORT, constants.TIMEOUT]:
        msg = f"MISSING {option} for {constants.DRIVER}"
        assert _config.has_option(constants.DRIVER, option), msg

    main_logger.debug(f"{constants.DRIVER} block ok")
    return True


def check_workers(_config: ConfigParser):
    for item, _ in _config.items():
        if constants.WORKER in item:
            for option in [constants.PORT, constants.TIMEOUT]:
                msg = f"MISSING {option} for {item}"
                assert _config.has_option(item, option), msg
    main_logger.debug(f"{constants.WORKER} blocks ok")
    return True

def check_ports(_config: ConfigParser):
    _ports = []
    for item, _ in _config.items():
        if _config.has_option(item, constants.PORT):
            _ports.append(_.get(constants.PORT))
    assert len(set(_ports))==len(_ports)
    main_logger.debug("NO PORT COLLISION")
    return True

def check_config(config: ConfigParser) -> ConfigParser:
    """
    Checks whether the config.ini file
    is properly constructed.
    """

    main_logger.debug("CHECKING CONFIG")
    check_manager(_config=config)
    check_driver(_config=config)
    check_workers(_config=config)
    check_ports(_config=config)
    main_logger.info("CONFIG IS PROPER")
    return config


def parse_configs(ini_file: str):
    """ Simply reads the *.ini file to ConfigParser class. """
    config = ConfigParser()
    config.optionxform = str
    config.read(ini_file)
    return check_config(config=config).items()


class Config:
    """
    Class to handle the config more elegantly.
    Although not necessarily the best choice.
    """
    def __init__(self, ini_path: str):
        self.path = ini_path
        self._config = dict(parse_configs(ini_file=self.path))
        self.manager = self._config[constants.MANAGER]
        self.driver = self._config[constants.DRIVER]
        self.workers = {
            f"{constants.WORKER}{ix+1}":item for ix, item in enumerate(
                self.list_workers(
                    _config=self._config
                )
            )
        }
        self.update_refresh_rate()

    def update_refresh_rate(self):
        """ Updates the default refresh rate of wait() process. """
        constants.REFRESH_RATE = int(
            self._config[constants.GENERAL][constants.refresh_rate]
        )

    @staticmethod
    def list_workers(_config: Dict) -> List:
        return [_config[item] for item in _config.keys() if constants.WORKER in item]

    @property
    def worker_ports(self):
        return [
            worker[constants.PORT] for worker in self.workers.values()
        ]

    @property
    def driver_port(self):
        return int(self.driver[constants.PORT])

    @property
    def refresh_rate(self):
        return self._config[constants.GENERAL][constants.refresh_rate]

    @property
    def M(self) -> int:
        return int(self.manager[constants.M])

    @property
    def N(self) -> int:
        return int(self.manager[constants.N])

config = Config(ini_path=constants.CONFIG.as_posix())


def local_port(port) -> str:
    return f"127.0.0.1:{port}"

def init_folders():
    empty_folders()
    for folder in [
        constants.INTERMEDIATE,
        constants.OUTPUT,
    ]:
        folder.mkdir(exist_ok=True)

def empty_folders():
    main_logger.debug("EMPTYING FOLDERS:")
    for folder in [
        constants.INTERMEDIATE,
        constants.OUTPUT,
    ]:
        if folder.exists():
            main_logger.debug(f"\t\t{folder.name}:")
            shutil.rmtree(folder)

def wait(seconds: int = constants.REFRESH_RATE):
    logging.debug(f"WAITING {seconds} SECONDS")
    time.sleep(seconds)
