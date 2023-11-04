import sys
import glob
from pathlib import Path
from typing import List, Dict

import grpc
import time

from concurrent import futures
from collections import Counter



import counter.server.worker_pb2 as worker
from counter.server.worker_pb2_grpc import (
    add_WorkerServicer_to_server as add_worker,
    WorkerServicer,
)

from counter.utils.constants import (
    OUTPUT, INTEMEDIATE,
)
from counter.utils import local_port, wait
from counter.utils.loggers import get_logger


class Worker(WorkerServicer):
    logger = get_logger("Worker")

    def __init__(self):
        super().__init__()

    def setDriverPort(self, request, context):
        self.driver_port = request.port
        self.logger.debug(f"RETRIEVED DRIVER PORT {request.port}")
        return worker.status(code=200)

    @classmethod
    def read_input_file(cls: "Worker", inputFile: str) -> List:
        """ Returns all substrings with alphabetic characters. """
        cls.logger.debug(f"READING {inputFile}")

        with open(inputFile, "r") as file:
            words = file.read().lower()
            words = words.split()

        return list(
            filter(
                lambda word: word.isalpha(),
                words,
            )
        )

    @classmethod
    def split_to_intermediate(
            cls: "Worker",
            no_of_reducers: int,
            words: List[str],
    ) -> List[List]:

        """ Splits words into intermediate buckets."""

        intermediate = [[] for i in range(no_of_reducers)]
        position = lambda x: ord(x) - 97

        for word in words:
            bucket_index = position(word[0]) % no_of_reducers
            intermediate[bucket_index].append(word)
        return intermediate


    @staticmethod
    def write_map_results(mapid: int, bucket_id: int, results: List):
        with open(
                Path(
                    INTEMEDIATE,
                    f"mr-{mapid}-{bucket_id}",
                ).as_posix(),  "w+") as file:
            file.write("\n".join(results))

    def map(self, request, context):
        print(type(request))
        print(type(context))
        import sys
        sys.exit()

        self.logger.debug("STARTING MAP PROCESS")
        words = self.read_input_file(inputFile=request.filePath)
        intermediate_files = self.split_to_intermediate(
            no_of_reducers=request.noOfReducers,
            words=words,
        )
        for bucket_id, intermediate_file in enumerate(intermediate_files):
            self.write_map_results(
                        mapid=request.mapID,
                        bucket_id=bucket_id,
                        results=intermediate_file,
                    )

        return worker.status(code=200)


    @classmethod
    def collect_intermediate_files(cls: "Worker", request_id):
        cls.logger.debug(f"COLLECTING INTERMEDIATE FILES")
        return glob.glob(f"./{INTEMEDIATE.name}/*-{request_id}")

    @classmethod
    def apply_counting(cls: "Worker", intermediate_files: List):
        cls.logger.debug(f"APPLYING COUNTING ON {len(intermediate_files)} FILES")
        counter = Counter([])
        for file in intermediate_files:
            with open(file, 'r') as content:
                words = content.read().split()
            counter.update(words)
        return counter

    @classmethod
    def write_reduce_results(cls: "Worker", reduce_id: int, results: Dict):
        write_path = Path(OUTPUT, f"out-{reduce_id}")
        cls.logger.debug(f"COLLECTING INTERMEDIATE FILES IN {write_path}")
        with open(write_path, 'w+') as file:
            file.write(
                "\n".join(
                    f"{word.capitalize()} {count}" for word, count in results.items()
                )
            )

    def reduce(self, request, context):
        self.logger.debug("STARTING REDUCE PROCESS")

        intermediate_files = self.collect_intermediate_files(request_id=request.id)
        final_results = self.apply_counting(intermediate_files=intermediate_files)
        self.write_reduce_results(reduce_id=request.id, results=final_results)

        return worker.status(code=200)



def server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    add_worker(Worker(), server)

    workerPort = sys.argv[1]
    server.add_insecure_port(local_port(workerPort))
    server.start()

    try:
        while True:
            wait(1)
    except KeyboardInterrupt:
        server.stop(0)


if __name__ == "__main__":
    server()