import sys
import grpc

from counter.server import driver_pb2
from counter.server import driver_pb2_grpc
from counter.utils import (
    init_folders,
    main_logger,
    local_port,
)
from counter.utils.constants import OUTPUT


def submit_task(port, filesDirectory, noOfReducers,noOfMappers, workerPorts ):
    """
    Submits a task to Workers via Driver.
        :param port: Driver port
        :param filesDirectory: Directory from where to read the files
        :param noOfReducers: Number of reduce operations
        :param noOfMappers: Number of map operations
        :param workerPorts: Ports of worker separated with a | e.g. '4001|4002'
    """
    init_folders()
    channel = grpc.insecure_channel(
        local_port(port=port)
    )

    try:
        grpc.channel_ready_future(channel).result(timeout=10)
    except grpc.FutureTimeoutError:
        sys.exit("Error connecting to server")
    else:
        stub = driver_pb2_grpc.DriverStub(channel)
        request = driver_pb2.processData(
            filesDirectory=filesDirectory,
            noOfReducers=int(noOfReducers),
            noOfMappers=int(noOfMappers),
            ports=workerPorts,
        )
        result = stub.startDriver(request)
        if result.code == 200:
            main_logger.info(
                f"FILES SENT TO COUNTING, RESULTS WILL "
                f"BE AVAILABLE IN {OUTPUT.name} FOLDER")
        else:
            main_logger.critical(f"COULD NOT SUBMIT COUNTING OF {filesDirectory}")
            main_logger.critical(result)
