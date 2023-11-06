from counter.client import Worker
from counter.utils.constants import MAP, REDUCE


def test_taskType_keys():
    """ Testing it here, as the constants are used in counter.grpc_files.Driver"""
    assert hasattr(Worker, MAP)
    assert hasattr(Worker, REDUCE)