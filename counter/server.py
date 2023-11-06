import glob
import uuid
import grpc

from concurrent import futures
from itertools import product
from typing import List, Tuple

from counter.grpc_files import driver_pb2
from counter.grpc_files import driver_pb2_grpc
from counter.manager import submit_task_to_driver
from counter.utils import (
    driver_logger as logger,
    local_port,
    config,
)
from counter.utils.constants import (
    INTERMEDIATE,
    OUTPUT, MAP,
    REDUCE, EID,
    NOTASKSYET,
    NOMORETASKS,
)


def no_more_tasks():
    """
    To indicate that the tasks are over.

    :return: taskMetadata
    """
    return driver_pb2.taskMetadata(
                mapID = 1000,
                taskID = EID,
                taskType=NOMORETASKS,
                reduceID = 1,
                inputFile= "-",
                noOfReducers= 1000,
        )

def come_back_later():
    """
    To indicate that nothing to process yet - but may come.

    :return: taskMetadata
    """
    return driver_pb2.taskMetadata(
                mapID = 2000,
                taskID = EID,
                taskType=NOTASKSYET,
                reduceID = 2,
                inputFile= "-",
                noOfReducers= 2000,
        )


class Driver(driver_pb2_grpc.DriverServicer):
    """
        A server class - dispatches tasks to workers
        upon request (via requestTask() invocation).

    """
    def __init__(self):
        self.noOfMappers: int = 0
        self.noOfReducers: int = 0
        self.pending_map_ids: List = []
        self.pending_raw_files: List = []
        self.pending_reduce_ids: List = []
        logger.info(f"-- init -- RUNNING ON PORT:{config.driver_port}")

        self.sent_tasks: List = [EID]
        self.recevied_tasks: List = [EID]


    @property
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

        finished = set(folder_content) == set(expected)
        if not finished:
            logger.debug("MAP TASKS NOT FINISHED")
            logger.debug(set(expected).difference(set(folder_content)))

        return finished

    @property
    def reduce_tasks_finished(self):
        folder_content = [file.name for file in OUTPUT.iterdir()]
        expected = [f"out-{rid}" for rid in range(
            self.noOfReducers
        )
                    ]
        finished = set(folder_content) == set(expected)
        if not finished:
            logger.debug("REDUCE TASKS NOT FINISHED")
            logger.debug(set(expected).difference(set(folder_content)))

        return finished

    def startDriver(self, request, context):
        """
        Folder with raw input files on which the
        map and reduce tasks will be performed are
        provided via this method. From here the Driver
        stores metadata on raw files, number of reduce
        operations (M) and map operations (N) to dispatch
        to running Workers upon request.

        """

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


    def define_map_task(self, input_file: str, no_of_reducers: int, map_id: int) -> Tuple:
        task_id = self.get_id()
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
                taskID = task_id,
                taskType= str(MAP),
                reduceID = 1,
                inputFile= str(input_file),
                noOfReducers= int(no_of_reducers),
        ), task_id


    def define_reduce_task(self, reduce_id: int) -> Tuple:
        task_id = self.get_id()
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
            taskID=task_id,
            taskType=str(REDUCE),
            reduceID=int(reduce_id),
            inputFile="-",
            noOfReducers=0
        ), task_id

    @staticmethod
    def get_id():
        return str(uuid.uuid4()).split("-")[-1]

    @property
    def sent_equal_received(self):
        sent_not_received = set(self.sent_tasks).difference(set(self.recevied_tasks))
        logger.debug(f"TASKS SENT NOT RECIEVED")
        logger.debug("\n".join(sent_not_received))

        return set(self.sent_tasks) == set(self.recevied_tasks)
    @property
    def all_tasks_finished(self):
        return all(
            [
                self.map_tasks_finished,
                self.sent_equal_received,
                self.reduce_tasks_finished,
                len(self.sent_tasks)>1,
            ]
        )

    def requestTask(self, request, context):
        """
            Dispatches tasks - one-by-one to running
            Workers upon request. The order of dispatching
            is the following.
                - map tasks
                - reduce tasks

        """
        if not self.all_tasks_finished:
            logger.debug("PENDING TASKS")

            if not self.map_tasks_finished:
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
                    logger.debug("PERHAPS ALL MAP TASKS FINISHED")

                except Exception as e:
                    logger.exception(e)


            if not self.reduce_tasks_finished:
                try:
                    logger.debug(f"PENDING reduceIDs {self.pending_reduce_ids}")
                    task, idx = self.define_reduce_task(
                        reduce_id=self.pending_reduce_ids.pop()
                    )
                    self.sent_tasks.append(idx)
                    return task

                except IndexError:
                    logger.debug("PERHAPS ALL REDUCE TASKS FINISHED")

                except Exception as e:
                    logger.exception(e)

            elif len(self.recevied_tasks) > 1:
                logger.info(f"NO TASKS RECEIVED SO FAR - SENDING A TASK PROMISE")
                return come_back_later()

        else:
            task = no_more_tasks()
            logger.info("ALL TASKS FINISHED")
            logger.debug(f"TASK {task}")
            return task

    def reportTask(self, request, context):
        """
        Once a Worker completes the task - it reports the Driver.
        The task id - generated in Driver - is stored to keep track
        of tasks. (#TODO task id might be a bit unnecessary)
        """

        logger.info(f"taskID: {request.taskID} RECEIVED")
        self.recevied_tasks.append(request.taskID)

        logger.debug(
            f"IN TOTAL RECEIVED: "
            f"{len(self.recevied_tasks)} TASKS"
            f" AND SENT {len(self.sent_tasks)}"
            )

        if self.all_tasks_finished:
            logger.debug("--- ALL TASKS FINISHED --- ")
            return driver_pb2.status(code=300)

        else:
            logger.debug("--- THERE ARE PENDING TASKS --- ")
            logger.debug(
                f"""
                self.map_tasks_finished {self.map_tasks_finished},
                self.sent_equal_received {self.sent_equal_received},
                self.reduce_tasks_finished {self.reduce_tasks_finished},

                """
            )
            return driver_pb2.status(code=200)

def start_driver(port: str, timeout: str, input_file: str = None):
    """
     Starts the Driver class.

    :param port: The port on which the Driver will be running.
    :param timeout: to shut down after running idly,
    :param input_file: Path to input file
                       (i.e. folder with raw text files)

    """
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    driver_pb2_grpc.add_DriverServicer_to_server(Driver(), server)
    server.add_insecure_port(local_port(port))

    try:
        server.start()
        if input_file:
            submit_task_to_driver(filesDirectory=input_file)

    except KeyboardInterrupt:
        server.stop(0)
    server.wait_for_termination(timeout=int(timeout))
