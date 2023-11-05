from counter.utils import (
    check_workers,
    check_manager,
    check_driver,
    check_ports,
)

def test_config_workers(config_file_content):
    assert check_workers(_config=config_file_content)

def test_config_manager(config_file_content):
    assert check_manager(_config=config_file_content)

def test_config_driver(config_file_content):
    assert check_driver(_config=config_file_content)

def test_config_ports(config_file_content):
    assert check_ports(_config=config_file_content)