import sys
import grpc

from counter.server import driver_pb2
from counter.server import driver_pb2_grpc
from counter.utils import (
    init_folders,
    main_logger,
    local_port,
)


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
    channel = grpc.insecure_channel(local_port(port=port))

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
        print(request)

        print(main_logger.info(stub.startDriver(request)))
