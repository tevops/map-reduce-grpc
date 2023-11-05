import glob
import json

import grpc
from typing import List

from itertools import product
from concurrent import futures

# from counter import empty_task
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
    return driver_pb2.taskMetadata(
        {
            "taskType": None,
            "taskData": None,
        }
    )

class Driver(driver_pb2_grpc.DriverServicer):

    noOfMappers: int
    noOfReducers: int
    pending_map_ids: List
    pending_raw_files: List
    pending_reduce_ids: List
    logger.info(f"-- init -- RUNNING ON PORT:{config.driver_port}")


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


        logger.info(f"WAITING FOR WORKERS TO ASK FOR TASKS WITH")
        self.pending_map_ids = [idx for idx in reversed(range(self.noOfMappers))]
        self.pending_reduce_ids = [idx for idx in reversed(range(self.noOfReducers))]
        self.pending_raw_files = glob.glob(f"{request.filesDirectory}/*.txt")
        logger.info(
            "".join(
                [
                    " {}: REDUCE tasks".format(self.noOfReducers),
                    " {}: MAP tasks OVER FILS:\n".format(self.noOfMappers),
                    "{}".format('\n'.join(self.pending_raw_files)),
                ]
            )
        )
        return driver_pb2.status(code=200)

    @staticmethod
    def define_map_task(input_file: str, no_of_reducers: int, map_id: int):
        return driver_pb2.taskMetadata(
                taskType=MAP,
                taskData=str(json.dumps(
                                    dict(
                                    map_id=map_id,
                                    input_file=input_file,
                                    no_of_reducers=no_of_reducers,

                                    )
                                )
                            )
                        )

    @staticmethod
    def define_reduce_task(reduce_id: int):
        return driver_pb2.taskMetadata(
                taskType=REDUCE,
                taskData=str(
                    json.dumps(dict(reduce_id=reduce_id))
                            )
                        )

    def check_task_status(self):
        assert all(
            [
                self.map_tasks_finished(),
                self.reduce_tasks_finished()
             ]
        )

    def requestTask(self, request, context):

        try:
            return self.define_map_task(
                input_file=self.pending_raw_files.pop(),
                map_id=self.pending_map_ids.pop(),
                no_of_reducers=self.noOfReducers
            )

        except IndexError:
            try:
                return self.define_reduce_task(
                    reduce_id=self.pending_reduce_ids.pop()
                )

            except IndexError:
                return empty_task()

    def reportTask(self, request, context):
        self.check_task_status()



def start_driver(port: str, timeout: str):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    driver_pb2_grpc.add_DriverServicer_to_server(Driver(), server)

    server.add_insecure_port(local_port(port))
    try:
        server.start()
    except KeyboardInterrupt:
        server.stop(0)
    server.wait_for_termination(timeout=int(timeout))
