import glob
import uuid
import grpc

from concurrent import futures
from itertools import product
from typing import List, Tuple

from counter.grpc_files import driver_pb2
from counter.grpc_files import driver_pb2_grpc
from counter.utils import (
    driver_logger as logger,
    local_port,
    config,
    wait,

)
from counter.utils.constants import (
    INTERMEDIATE,
    OUTPUT, MAP,
    REDUCE,
)


def empty_task():
    return driver_pb2.taskMetadatataskMetadata(
                mapID = 0,
                taskID = "00000000000x",
                taskType= "EMPTY-TASK",
                reduceID = 1,
                inputFile= "-",
                noOfReducers= 0,
        )

class Driver(driver_pb2_grpc.DriverServicer):

    def __init__(self):
        self.noOfMappers: int = 0
        self.noOfReducers: int = 0
        self.pending_map_ids: List = []
        self.pending_raw_files: List = []
        self.pending_reduce_ids: List = []
        logger.info(f"-- init -- RUNNING ON PORT:{config.driver_port}")

        self.sent_tasks: List = []
        self.recevied_tasks: List = []

    def map_tasks_finished(self) -> bool:
        folder_content = [
            file.name for file in INTERMEDIATE.iterdir()
        ]
        expected = [
            f"mr-{mid}-{rid}" for mid, rid in product(
                range(self.noOfMappers),
                range(self.noOfReducers),
            )
        ]
        finished = sorted(folder_content) == sorted(expected)
        if not finished:
            logger.debug("MAP TASKS NOT FINISHED")
        return finished

    def reduce_tasks_finished(self):
        folder_content = [file.name for file in OUTPUT.iterdir()]
        expected = [f"out-{rid}" for rid in range(
            self.noOfReducers
        )
                    ]
        finished = sorted(folder_content) == sorted(expected)
        if not finished:
            logger.debug("REDUCE TASKS NOT FINISHED")
        return finished

    def startDriver(self, request, context):
        self.noOfMappers = request.noOfMappers
        self.noOfReducers = request.noOfReducers


        self.pending_map_ids = [idx for idx in reversed(range(self.noOfMappers))]
        self.pending_reduce_ids = [idx for idx in reversed(range(self.noOfReducers))]
        self.pending_raw_files = glob.glob(f"{request.filesDirectory}/*.txt")
        logger.info(
            "".join(
                [
                    " {} REDUCE tasks".format(self.noOfReducers),
                    " {} MAP tasks OVER FILS:\n".format(self.noOfMappers),
                    "{}".format('\n'.join(self.pending_raw_files)),
                ]
            )
        )
        logger.info(f"WAITING FOR WORKERS TO ASK FOR TASKS")
        logger.debug(f"PENDING mapIDs {self.pending_map_ids}")
        logger.debug(f"PENDING reduceIDs {self.pending_reduce_ids}")

        return driver_pb2.status(code=200)

    @staticmethod
    def define_map_task(input_file: str, no_of_reducers: int, map_id: int) -> Tuple:
        task_id = uuid.uuid4()
        """
            int32 mapID = 1;
            string taskID = 2;
            string taskType = 3;
            int32 reduceID = 4;
            string inputFile = 5;
            int32 noOfReducers = 6;
        """

        return driver_pb2.taskMetadata(
                mapID = int(map_id),
                taskID = str(task_id),
                taskType= str(MAP),
                reduceID = 1,
                inputFile= str(input_file),
                noOfReducers= int(no_of_reducers),
        ), task_id

    @staticmethod
    def define_reduce_task(reduce_id: int) -> Tuple:
        task_id = uuid.uuid4()
        """
            int32 mapID = 1;
            string taskID = 2;
            string taskType = 3;
            int32 reduceID = 4;
            string inputFile = 5;
            int32 noOfReducers = 6;
        """

        return driver_pb2.taskMetadata(
            mapID=0,
            taskID=str(task_id),
            taskType=str(REDUCE),
            reduceID=int(reduce_id),
            inputFile="-",
            noOfReducers=0
        ), task_id

    def all_tasks_finished(self):
        return all(
            [
                self.map_tasks_finished(),
                self.reduce_tasks_finished(),
                set(self.sent_tasks) == set(self.recevied_tasks),

            ]
        )

    def requestTask(self, request, context):
        try:
            logger.debug(f"PENDING mapIDs {self.pending_map_ids}")
            task, idx = self.define_map_task(
                input_file=self.pending_raw_files.pop(),
                map_id=self.pending_map_ids.pop(),
                no_of_reducers=self.noOfReducers
            )
            self.sent_tasks.append(idx)
            return task

        except IndexError:
            logger.debug("ALL MAP TASKS FINISHED")
            try:
                logger.debug(f"PENDING reduceIDs {self.pending_reduce_ids}")
                task, idx = self.define_reduce_task(
                    reduce_id=self.pending_reduce_ids.pop()
                )
                self.sent_tasks.append(idx)
                return task

            except IndexError:
                logger.debug("ALL REDUCE TASKS FINISHED")
                if self.all_tasks_finished():
                    task = empty_task()
                    logger.info("ALL TASKS FINISHED")
                    logger.debug("TASK", task)
                    return task
                else:
                    wait()

    def reportTask(self, request, context):
        logger.info(f"taskID: {request.taskID} RECEIVED")
        self.recevied_tasks.append(request.taskID)
        logger.debug("IN TOTAL RECEIVED:", len(self.recevied_tasks))


def start_driver(port: str, timeout: str):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    driver_pb2_grpc.add_DriverServicer_to_server(Driver(), server)
    server.add_insecure_port(local_port(port))
    try:
        server.start()
    except KeyboardInterrupt:
        server.stop(0)
    server.wait_for_termination(timeout=int(timeout))
