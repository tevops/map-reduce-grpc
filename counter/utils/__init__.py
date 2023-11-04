# noqa: flake8
import logging
import time

from .constants import INTEMEDIATE, OUTPUT

def local_port(port) -> str:
    return f"127.0.0.1:{port}"


def init_folders():
    for folder in [INTEMEDIATE, OUTPUT]:
        folder.mkdir(exist_ok=True)

def wait(seconds: int = 1):
    logging.debug(f"WAITING {seconds} SECONDS")
    time.sleep(seconds)