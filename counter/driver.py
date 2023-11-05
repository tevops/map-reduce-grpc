import glob
from itertools import product

import grpc


from concurrent import futures


from counter.server import worker_pb2
from counter.server import worker_pb2_grpc

from counter.server import driver_pb2
from counter.server import driver_pb2_grpc

from counter.utils import (
    driver_logger as logger,
    local_port,
    config,
    wait,

)
from counter.utils.constants import (
    INTERMEDIATE,
    OUTPUT,
)


class Driver(driver_pb2_grpc.DriverServicer):

    def __init__(self) -> None:
        super().__init__()
        self.workers = {}
        self.port=int(config.driver_port)

        self.no_of_reduce_tasks_submitted: int = 0
        self.no_of_map_tasks_submitted: int = 0

        logger.debug("-- init -- ")


    def map_tasks_finished(self) -> bool:
        folder_content = [
            file.name for file in INTERMEDIATE.iterdir()
        ]
        expected = [
            f'mr-{mid}-{rid}' for mid, rid in product(
                range(self.no_of_map_tasks_submitted),
                range(self.no_of_reduce_tasks_submitted),
            )
        ]
        finished = sorted(folder_content) == sorted(expected)
        if not finished:
            logger.debug("MAP TASKS NOT FINISHED")
        return finished
    def reduce_tasks_finished(self):
        folder_content = [file.name for file in OUTPUT.iterdir()]
        expected = [f'out-{rid}' for rid in range(
            self.no_of_reduce_tasks_submitted
        )
                    ]
        finished = sorted(folder_content) == sorted(expected)
        if not finished:
            logger.debug("REDUCE TASKS NOT FINISHED")
        return finished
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
        self.no_of_reduce_tasks_submitted = request.noOfReducers
        self.no_of_map_tasks_submitted = request.noOfMappers
        logger.debug(
            f"STARTING ON PORT:{self.port} WITH "
            f"{self.no_of_reduce_tasks_submitted}: ReduceTasks "
            f"and {self.no_of_map_tasks_submitted}: MapTasks   ")

        input_files = glob.glob(f"{request.filesDirectory}/*.txt")
        logger.debug(f"Inputfiles {input_files}")

        logger.debug(f"LOOKING FOR WORKERS ON PORT: {config.worker_ports}")
        for port in config.worker_ports:
            channel = grpc.insecure_channel(local_port(port))
            logger.debug(f"CONNETCTING TO WORKER ON: {channel}")
            try:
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
        while not self.map_tasks_finished():
            with futures.ThreadPoolExecutor() as executor:
                map_id_counter = 0

                for file_path in input_files:
                    logger.debug(f"PROCESSING {file_path}")
                    if map_id_counter >= self.no_of_map_tasks_submitted:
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
                        no_of_reducers=self.no_of_reduce_tasks_submitted,
                    )

                    map_id_counter += 1
                wait(seconds=2)
        logger.debug(f"MAP TASKS FINISHED")

        logger.debug(f"SUBMITTING REDUCE TASKS")
        while not self.reduce_tasks_finished():
            with futures.ThreadPoolExecutor() as executor:

                for reduceID in range(self.no_of_reduce_tasks_submitted):
                    available_worker = self.retrieve_available_worker()

                    while available_worker == False:
                        wait(seconds=3)
                        available_worker = self.retrieve_available_worker()

                    executor.submit(
                        self.reduceTasks,
                        reducer_id=reduceID,
                        port=available_worker,
                    )
                wait(seconds=2)
        logger.debug(f"REDUCE TASKS FINISHED")
        return driver_pb2.status(code=200)



def start_driver(port: str, timeout: str):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    driver_pb2_grpc.add_DriverServicer_to_server(Driver(), server)

    server.add_insecure_port(local_port(port))
    try:
        server.start()
    except KeyboardInterrupt:
        server.stop(0)
    server.wait_for_termination(timeout=int(timeout))
