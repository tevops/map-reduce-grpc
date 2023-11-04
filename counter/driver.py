import sys
import glob
import grpc

from typing import Union


from concurrent import futures


from counter.server import worker_pb2
from counter.server import worker_pb2_grpc

from counter.server import driver_pb2
from counter.server import driver_pb2_grpc

from counter.utils import (
    local_port, wait,
    driver_logger as logger,
)

class Driver(driver_pb2_grpc.DriverServicer):

    def __init__(self) -> None:
        super().__init__()
        self.port=4000 # fixme - retrieve from config
        self.workers = {}
        logger.debug("-- init -- ")

    def retrieve_available_worker(self):
        for port, worker in self.workers.items():
            if worker[0] == 0:
                logger.debug(f"FOUND AVAILABLE WORKER ON PORT: {port}")
                return port

        return False

    def mapTasks(self, port: str, file_path: str, map_id: int, no_of_reducers: int):
        self.workers[port][0] = 1

        try:
            request = worker_pb2.mapMetadata(
                mapID=map_id,
                filePath=file_path,
                noOfReducers=no_of_reducers
            )

        except Exception as e:
            logger.exception(e)

        response = self.workers[port][1].map(request)

        if response.code != 200:
            logger.exception(
                f"ERRORS ENCOUNTERED WHILE SUBMITTING"
                f" MAP TASK {map_id} TO {port}"
            )

        self.workers[port][0] = 0
        return

    def reduceTasks(self, port, reducer_id):
        self.workers[port][0] = 1

        try:
            request = worker_pb2.reducerMetadata(id=reducer_id)
        except Exception as e:
            logger.exception(e)

        response = self.workers[port][1].reduce(request)

        if response.code != 200:
            logger.exception(
                f"ERRORS ENCOUNTERED WHILE SUBMITTING"
                f" REDUCE TASK {reducer_id} TO {port}"
            )

        self.workers[port][0] = 0

        return

    def startDriver(self, request, context):
        no_of_reduce_tasks = request.noOfReducers
        noOfMapTasks = request.noOfMappers

        logger.debug(
            f"STARTING ON PORT:{self.port} WITH "
            f"{no_of_reduce_tasks}: ReduceTasks and "
            f"{noOfMapTasks}: MapTasks")

        inputFiles = glob.glob(f"{request.filesDirectory}/*.txt")
        logger.debug(f"Inputfiles {inputFiles}")

        worker_ports = [int(port) for port in request.ports.split(',')]
        logger.debug(f"WorkerPort: {worker_ports}")

        for port in worker_ports:

            channel = grpc.insecure_channel(local_port(port))
            try:
                logger.debug(f"CONNETCTING TO WORKER ON: {channel}")
                grpc.channel_ready_future(channel).result(timeout=10)

            except grpc.FutureTimeoutError:
                logger.exception(f"COULD NOT CONNECT: {channel}")

            self.workers[port] = [0, worker_pb2_grpc.WorkerStub(channel)]
            request = worker_pb2.driverPort(port=self.port)

            logger.debug(f"CREATING REQUEST")
            statusCode = self.workers[port][1].setDriverPort(request)

            if statusCode.code != 200:
                logger.exception("Error in setting driver port")

        logger.debug(f"SUBMITTING MAP TASKS")
        with futures.ThreadPoolExecutor() as executor:
            map_id_counter = 0

            for file_path in inputFiles:
                logger.debug(f"PROCESSING {file_path}")
                if map_id_counter >= noOfMapTasks:
                    map_id_counter = 0

                available_worker = self.retrieve_available_worker()
                while available_worker == False:
                    wait(seconds=3)
                    available_worker = self.retrieve_available_worker()

                executor.submit(
                    self.mapTasks,
                    file_path=file_path,
                    map_id=map_id_counter,
                    port=available_worker,
                    no_of_reducers=no_of_reduce_tasks,
                )

                map_id_counter += 1

        logger.debug(f"SUBMITTING REDUCE TASKS")
        with futures.ThreadPoolExecutor() as executor:

            for reduceID in range(no_of_reduce_tasks):
                available_worker = self.retrieve_available_worker()

                while available_worker == False:
                    wait(seconds=3)
                    available_worker = self.retrieve_available_worker()

                executor.submit(
                    self.reduceTasks,
                    reducer_id=reduceID,
                    port=available_worker,
                )

        return driver_pb2.status(code=200)



def start_driver(port: str, timeout: int):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    driver_pb2_grpc.add_DriverServicer_to_server(Driver(), server)

    server.add_insecure_port(local_port(port))
    server.start()

    try:
        while True:
            wait(seconds=1)
            logger.debug(f"RUNNING ON PORT {port}")

    except KeyboardInterrupt:
        server.stop(0)
