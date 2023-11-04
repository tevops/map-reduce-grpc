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

from counter.utils import LoggedClass
from counter.utils.constants import intermediate_folder, out_folder
from counter.utils.loggers import get_logger


class Worker(WorkerServicer):

    def __init__(self):
        self.logger = get_logger("Worker")
        super().__init__()

    def setDriverPort(self, request, context):
        self.driver_port = request.port
        self.logger.debug(f"RETRIEVED DRIVER PORT {request.port}")
        return worker.status(code=200)


    def read_input_file(self, inputFile: str) -> List:
        """ Returns all substrings with alphabetic characters. """
        self.logger.debug(f"READING {inputFile}")

        with open(inputFile, "r") as file:
            words = file.read().lower()
            words = words.split()

        return list(
            map(
                lambda word: word.isalpha(),
                words,
            )
        )


    @staticmethod
    def write_map_results(mapid, bucket_id, file):
        with open(
                Path(
                    intermediate_folder,
                    f"mr-{mapid}-{bucket_id}",
                ).as_posix(),  "w+") as file:
            file.write("\n".join(file))

    def map(self, request, context):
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
                        file=intermediate_file,
                    )

        return worker.status(code=200)

    def apply_counting(self, intermediate_files: List):
        self.logger.debug(f"APPLYING COUNTING ON {len(intermediate_files)} FILES")
        counter = Counter([])

        words = ""
        for file in intermediate_files:
            with open(file, 'r') as content:
                words = content.read().split()
            counter.update(words)
        return counter

    def collect_intermediate_files(self, request_id):
        self.logger.debug(f"COLLECTING INTERMEDIATE FILES")
        return glob.glob(f"./intermediate/*-{request_id}")

    def write_reduce_results(self, reduce_id, results: Dict):
        write_path = Path(out_folder,f"out-{reduce_id}")
        self.logger.debug(f"COLLECTING INTERMEDIATE FILES IN {write_path}")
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

    def split_to_intermediate(self, no_of_reducers: int, words: List[str]) -> List[List]:
        """ Splits words into intermediate buckets."""

        intermediate = [[] for i in range(no_of_reducers)]
        position = lambda x: ord(x) - 97

        for word in words:
            bucket_index = position(word[0]) % no_of_reducers
            intermediate[bucket_index].append(word)
        return intermediate


def server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    add_worker(Worker(), server)

    workerPort = sys.argv[1]  # pick port worker is supposed to run on as specified by user
    server.add_insecure_port(f"127.0.0.1:{workerPort}")
    server.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        server.stop(0)


if __name__ == "__main__":
    server()