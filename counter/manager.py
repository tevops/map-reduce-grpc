import sys
import grpc

from counter.utils import config, constants
from counter.grpc_files import (
    worker_pb2_grpc,
    worker_pb2,
    driver_pb2,
)
from counter.grpc_files import driver_pb2_grpc
from counter.utils import (
    init_folders,
    main_logger,
    local_port,
)
from counter.utils.constants import OUTPUT


def submit_task_to_driver(filesDirectory: str):
    """
    Submits a task to Driver.
        :param filesDirectory: Directory from where to read the files
    """
    init_folders()
    channel = grpc.insecure_channel(
        local_port(port=config.driver_port)
    )

    try:
        grpc.channel_ready_future(channel).result(timeout=10)
    except grpc.FutureTimeoutError:
        sys.exit(
            f"ERROR CONNECTING THE DRIVER "
            f"ON PORT {config.driver_port} "
            f"; MAKE SURE IT'S UP & RUNNING."
        )
    else:
        stub = driver_pb2_grpc.DriverStub(channel)
        result = stub.startDriver(
            driver_pb2.processData(
                filesDirectory=filesDirectory,
                noOfReducers=config.M,
                noOfMappers=config.N,
            )
        )
        if result.code == 200:
            main_logger.info(
                f"FILES SENT TO COUNTING, RESULTS WILL "
                f"BE AVAILABLE IN {OUTPUT.name} FOLDER")
        else:
            main_logger.critical(f"COULD NOT SUBMIT COUNTING OF {filesDirectory}")
            main_logger.critical(result)



def engage_worker(worker: str):
    """
    Pushes a running Worker to ask for task.
    """
    worker_config =config.workers[worker]
    port = worker_config.get(constants.PORT)

    channel = grpc.insecure_channel(
        local_port(port=port)
    )

    try:
        grpc.channel_ready_future(channel).result(timeout=10)
    except grpc.FutureTimeoutError:
        sys.exit(
            f"ERROR CONNECTING THE WORKER ON PORT {port}"
            f"; MAKE SURE IT'S UP & RUNNING."
        )
    else:
        stub = worker_pb2_grpc.WorkerStub(channel)
        result = stub.askForTask(
            worker_pb2.requestFrom(port=int(config.driver_port))
        )
        if result.code == 200:
            main_logger.info(f"{worker} STARTED ENGAGING")
        else:
            main_logger.critical(f"COULD NOT ENGAGE {worker}")
            main_logger.critical(result)
